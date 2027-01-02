use super::*;

#[test]
fn commissioning_host_is_a_valid_initiator_nqn() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let host = manager.commissioning_host();
    assert!(
        crate::distributed::nvmeof::live_connect::valid_nqn(&host),
        "commissioning host is not a valid NQN: {host}"
    );
    assert!(host.starts_with(NQN_PREFIX), "{host}");
    assert!(host.ends_with("commission"), "{host}");
    manager.shutdown().unwrap();
}

#[test]
fn empty_sealed_directory_without_target_id_is_adopted() {
    let f = Fixture::new();
    let manager = f.open().unwrap();
    let identity = manager.identity().unwrap();
    drop(manager);
    fs::remove_file(f.config.state_dir.join(TARGET_ID)).unwrap();
    let mut reopened = reopen_after_drop(&f, None).unwrap();
    assert_ne!(
        reopened.identity().unwrap().registry_id,
        identity.registry_id
    );
    assert!(f.config.state_dir.join(TARGET_ID).is_file());
    reopened.shutdown().unwrap();
}

#[test]
fn missing_state_directory_reports_operation_and_exact_path() {
    let f = Fixture::new();
    let path = f.config.state_dir.join("missing-live-nvmeof");
    let error = check_path(&path, true).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    let message = error.to_string();
    assert!(message.contains("inspect protected target path"));
    assert!(message.contains(path.to_str().unwrap()));
    assert!(!path.exists());
}

fn inline_data_size(f: &Fixture, port: u16) -> Option<String> {
    let port = f.configfs.join("ports").join(port.to_string());
    optional_attribute(&port.join("param_inline_data_size")).unwrap()
}

#[test]
fn only_the_public_rdma_port_asks_for_larger_inline_data() {
    for (transport, public) in [
        (NvmeofTransport::Tcp, "-1"),
        (NvmeofTransport::Rdma, "16384"),
    ] {
        let mut f = Fixture::new();
        f.config.transport = transport;
        let _manager = f.open().unwrap();
        assert_eq!(
            inline_data_size(&f, f.config.port_id).as_deref(),
            Some(public)
        );
        assert_eq!(
            inline_data_size(&f, f.config.commissioning_port_id).as_deref(),
            Some("-1")
        );
    }
}

#[test]
fn rdma_port_comes_up_when_the_kernel_has_no_inline_data_size() {
    let mut f = Fixture::new();
    f.config.transport = NvmeofTransport::Rdma;
    let port = f.configfs.join("ports").join(f.config.port_id.to_string());
    let attribute = port.join("param_inline_data_size");
    let removed = attribute.clone();
    let mut manager = f
        .open_with(Box::new(move |_index| match fs::remove_file(&removed) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }))
        .unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    assert!(!attribute.exists());
    assert!(port.join("subsystems").join(&binding.nqn).exists());
    manager.shutdown().unwrap();
}

#[test]
fn the_first_cause_of_a_quarantine_is_kept() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    manager.set_configfs_hook(Box::new(|_| Err(io::Error::other("disk on fire"))));
    let name = f.name(0);
    manager
        .export_permanent(&name, f.file.clone(), false)
        .unwrap_err();
    let cause = manager.poisoned.clone().unwrap();
    assert_eq!(
        cause,
        format!("export {} nsid {}: disk on fire", name.nqn, name.nsid)
    );
    // Every later call is refused, and a later failure does not replace it.
    let refused = manager
        .export_permanent(&name, f.file.clone(), false)
        .unwrap_err();
    assert!(refused.to_string().contains("quarantined"), "{refused}");
    manager.shutdown().unwrap_err();
    assert_eq!(manager.poisoned, Some(cause));
}

#[test]
fn missing_configfs_attribute_reports_operation_and_exact_path() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let relative = Path::new("ports/42/addr_traddr");
    let path = f.configfs.join(relative);
    fs::remove_file(&path).unwrap();
    let error = manager.put(relative, "127.0.0.1").unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    let message = error.to_string();
    assert!(message.contains("open target attribute for write"));
    assert!(message.contains(path.to_str().unwrap()));
    fs::write(path, "127.0.0.1").unwrap();
    manager.shutdown().unwrap();
}

/// A forked child inherits a copy of the scope-lock descriptor, and `flock`
/// lives on the open file description, so the copy alone keeps the scope
/// owned after the manager is dropped. The refusal is the correct fail-fast
/// verdict; the scope frees when the last copy closes. This proves the
/// mechanism `reopen_after_drop` tolerates, and that the lock (not the
/// fixture's state) is what refused the reopen.
#[test]
fn a_copied_scope_lock_descriptor_refuses_the_reopen_until_it_closes() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let identity = manager.identity().unwrap();
    manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let fd = manager.scope_lock_descriptor_for_test();
    // SAFETY: `fd` is the live descriptor owned by `manager`; `dup` returns a
    // new owned descriptor or -1.
    let copied = unsafe { libc::dup(fd) };
    assert!(copied >= 0, "dup the scope-lock descriptor");
    drop(manager);
    let error = match f.open_existing(identity) {
        Ok(_) => panic!("the copied descriptor still owns the scope"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists, "{error}");
    assert!(
        error
            .to_string()
            .contains("another live target owns configfs scope"),
        "{error}"
    );
    // SAFETY: `copied` is an owned descriptor returned by `dup` above.
    let closed = unsafe { libc::close(copied) };
    assert_eq!(closed, 0, "close the copied descriptor");
    let mut reopened = reopen_after_drop(&f, Some(identity))
        .expect("the scope frees when its last descriptor closes");
    reopened.shutdown().unwrap();
}

#[test]
fn second_manager_for_scope_is_refused() {
    let f = Fixture::new();
    let mut first = f.open().unwrap();
    let mut second = f.config.clone();
    second.state_dir = f._tmp.path().join("second-state");
    fs::create_dir(&second.state_dir).unwrap();
    let error = match LiveTargetManager::open_fixture(second, f.configfs.clone()) {
        Ok(_) => panic!("a second manager adopted the same configfs scope"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    assert!(
        error
            .to_string()
            .contains("another live target owns configfs scope"),
        "{error}"
    );
    first.shutdown().unwrap();
}

#[test]
fn fifteen_exclusive_owners_share_configfs_without_sharing_objects() {
    let tmp = TempDir::new("live-target-fifteen").unwrap();
    let configfs = tmp.path().join("configfs");
    fs::create_dir(&configfs).unwrap();
    for dir in ["hosts", "ports", "subsystems"] {
        fs::create_dir(configfs.join(dir)).unwrap();
    }
    let mut managers = Vec::new();
    let mut subsystems = std::collections::BTreeSet::new();
    for index in 0..15u32 {
        let database = [index as u8 / 5 + 1; 16];
        let partition = index % 5;
        let mut config = wal(database, partition).0;
        config.state_dir = tmp.path().join(format!("owner-{index}"));
        config.port_id += 2 * index as u16;
        config.commissioning_port_id += 2 * index as u16;
        config.service += 2 * index as u16;
        config.commissioning_service += 2 * index as u16;
        fs::create_dir(&config.state_dir).unwrap();
        let path = tmp.path().join(format!("wal-{index}"));
        fs::write(&path, [0; 4096]).unwrap();
        let metadata = fs::metadata(&path).unwrap();
        let file = LiveFileIdentity {
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
            bytes: metadata.len(),
            block_size: 4096,
        };
        let mut manager = LiveTargetManager::open_fixture(config, configfs.clone()).unwrap();
        let name = super::super::live_storage::wal_export_name(1024, database, partition, 1, 0);
        let binding = manager.export_permanent(&name, file, false).unwrap();
        assert!(subsystems.insert(binding.nqn));
        managers.push(manager);
    }
    assert_eq!(subsystems.len(), 15);
    for manager in &mut managers {
        manager.shutdown().unwrap();
    }
    for name in ["hosts", "ports", "subsystems"] {
        assert_eq!(fs::read_dir(configfs.join(name)).unwrap().count(), 0);
    }
}

#[test]
fn reopen_removes_unrecorded_scoped_subsystem() {
    let f = Fixture::new();
    let name = format!("{}sub-{}", f.scope(), "ab".repeat(16));
    let sub = f.configfs.join("subsystems").join(&name);
    fs::create_dir(&sub).unwrap();
    fs::create_dir(sub.join("namespaces")).unwrap();
    fs::create_dir(sub.join("allowed_hosts")).unwrap();
    fs::write(sub.join("attr_allow_any_host"), "0").unwrap();
    let ns = sub.join("namespaces/1");
    fs::create_dir(&ns).unwrap();
    fs::write(ns.join("device_path"), f.file.path.to_str().unwrap()).unwrap();
    fs::write(ns.join("device_uuid"), uuid([3; 16])).unwrap();
    fs::write(ns.join("buffered_io"), "1").unwrap();
    fs::write(ns.join("enable"), "1").unwrap();
    let mut manager = f.open().unwrap();
    assert!(!sub.exists());
    assert_eq!(
        manager.sealed_file(&f.file.path).unwrap().as_ref(),
        Some(&f.file)
    );
    manager.shutdown().unwrap();
}

#[test]
fn foreign_scope_objects_survive_reopen() {
    let f = Fixture::new();
    let foreign = f
        .configfs
        .join("subsystems")
        .join("nqn.2026-01.local.other:sub-x");
    fs::create_dir(&foreign).unwrap();
    fs::create_dir(foreign.join("namespaces")).unwrap();
    let port = f.configfs.join("ports/99");
    fs::create_dir(&port).unwrap();
    for (key, value) in [
        ("addr_trtype", "tcp"),
        ("addr_adrfam", "ipv4"),
        ("addr_traddr", "192.0.2.1"),
        ("addr_trsvcid", "4420"),
    ] {
        fs::write(port.join(key), value).unwrap();
    }
    fs::create_dir(port.join("subsystems")).unwrap();
    let mut manager = f.open().unwrap();
    assert!(foreign.is_dir());
    assert!(port.is_dir());
    manager.shutdown().unwrap();
    assert!(foreign.is_dir());
    assert!(port.is_dir());
}

#[test]
fn existing_unowned_port_is_never_adopted() {
    let f = Fixture::new();
    let port = f.configfs.join("ports/42");
    fs::create_dir(&port).unwrap();
    assert!(f.open().is_err());
    assert!(port.is_dir());
}
