use super::*;

/// A power loss must not leave a marker whose file or file name is lost, so a
/// marker is published only after both syncs: a failed one publishes nothing,
/// also for the other files of its batch, and a retry succeeds.
#[test]
fn a_marker_is_published_only_after_its_file_and_directory_are_synced() {
    for (batch, fail_directory) in [(false, false), (false, true), (true, false), (true, true)] {
        let f = Fixture::new();
        let manager = f.open().unwrap();
        let directory = f._tmp.path().join("epoch");
        fs::create_dir(&directory).unwrap();
        let path = directory.join("wal");
        fs::write(&path, [7u8; 4096]).unwrap();
        let metadata = fs::metadata(&path).unwrap();
        let second = LiveFileIdentity {
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
            ..f.file.clone()
        };
        let mut files = vec![&second];
        if batch {
            files.insert(0, &f.file);
        }
        let seal = || match batch {
            true => manager.write_sealed_all(files.iter().copied()),
            false => manager.write_sealed(&second).map(drop),
        };
        FAIL_MARKED_SYNC.lock().push(if fail_directory {
            directory.clone()
        } else {
            second.path.clone()
        });

        seal().unwrap_err();
        for file in &files {
            assert_eq!(manager.sealed_file(&file.path).unwrap(), None);
        }
        let pending = fs::read_dir(f.config.state_dir.join("sealed"))
            .unwrap()
            .count();
        assert_eq!(pending, 0, "no staged marker is left");

        seal().unwrap();
        for file in &files {
            assert_eq!(
                manager.sealed_file(&file.path).unwrap().as_ref(),
                Some(*file)
            );
        }
    }
}

#[test]
fn inode_reuse_on_different_wal_path_does_not_match_marker() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let mut old = f.file.clone();
    old.path = f._tmp.path().join("previous-wal");
    manager.write_sealed(&old).unwrap();
    assert_eq!(manager.sealed_file(&old.path).unwrap(), Some(old));
    assert!(manager.sealed_file(&f.file.path).unwrap().is_none());
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    manager.revoke(&binding).unwrap();
    manager.shutdown().unwrap();
}

#[test]
fn replaced_sealed_directory_blocks_recovery() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let identity = manager.identity().unwrap();
    manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    drop(manager);
    let sealed = f.config.state_dir.join("sealed");
    fs::rename(&sealed, f.config.state_dir.join("sealed-original")).unwrap();
    fs::create_dir(&sealed).unwrap();
    let error = match reopen_after_drop(&f, Some(identity)) {
        Ok(_) => panic!("a replaced sealed directory was accepted"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    assert_eq!(
        error.to_string(),
        "sealed marker directory identity changed"
    );
}

#[test]
fn persisted_owner_identity_rejects_missing_or_replaced_identity() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let identity = manager.identity().unwrap();
    manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    drop(manager);
    let mut wrong = identity;
    wrong.registry_id[0] ^= 1;
    assert!(f.open_existing(wrong).is_err());
    fs::remove_file(f.config.state_dir.join(TARGET_ID)).unwrap();
    assert!(f.open_existing(identity).is_err());
}

#[test]
fn replaced_backing_file_blocks_revocation_claim() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let namespace = f
        .configfs
        .join("subsystems")
        .join(&binding.nqn)
        .join("namespaces/1");
    fs::rename(&f.file.path, f._tmp.path().join("old-wal")).unwrap();
    fs::write(&f.file.path, vec![9u8; 4096]).unwrap();
    assert!(manager.revoke(&binding).is_err());
    assert_eq!(attribute(&namespace.join("enable")).unwrap(), "1");
    drop(manager);
    // Recovery disables the namespace and seals the file it named.
    let mut reopened = reopen_after_drop(&f, None).unwrap();
    assert!(!namespace.exists());
    assert!(reopened.sealed_file(&f.file.path).unwrap().is_some());
    reopened.shutdown().unwrap();
}

/// Retiring a deleted WAL syncs its directory, then removes the marker and
/// syncs the marker directory. A crash before the marker removal is durable
/// leaves the marker of an absent file, and a restarted owner repeats the
/// retirement.
#[test]
fn crash_before_tombstone_release_is_durable_repeats_retirement() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let identity = manager.identity().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    manager.revoke(&binding).unwrap();
    fs::remove_file(&f.file.path).unwrap();
    drop(manager);
    let mut reopened = reopen_after_drop(&f, Some(identity)).unwrap();
    assert_eq!(
        reopened.sealed_file(&f.file.path).unwrap().as_ref(),
        Some(&f.file)
    );
    reopened.retire_deleted_file(&f.file).unwrap();
    assert!(reopened.sealed_file(&f.file.path).unwrap().is_none());
    reopened.shutdown().unwrap();
}

/// The unlink of a retired file frees its inode, and a newer WAL file can take
/// it before the cleanup runs. That file's export is not the retired file. A
/// hard link puts the newer path on the inode here.
#[test]
fn retirement_cleanup_ignores_a_newer_export_on_the_retired_inode() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    manager.revoke(&binding).unwrap();
    let newer = LiveFileIdentity {
        path: f.file.path.with_file_name("wal_0000000000000009"),
        ..f.file.clone()
    };
    fs::hard_link(&f.file.path, &newer.path).unwrap();
    fs::remove_file(&f.file.path).unwrap();
    manager.export_permanent(&f.name(1), newer, false).unwrap();
    manager.retire_deleted_file(&f.file).unwrap();
    assert!(manager.sealed_file(&f.file.path).unwrap().is_none());
    manager
        .finish_retired_file(&f.file.path, f.file.device, f.file.inode)
        .unwrap();
    manager.shutdown().unwrap();
}

/// A restart refuses a file shorter than the synced end requires; a file past
/// it may be empty, as nothing in it was promised.
#[test]
fn a_synced_wal_file_must_keep_its_synced_bytes() {
    let temp = tempdir::TempDir::new("synced-wal-geometry").unwrap();
    let epoch = temp.path().join("epoch_0000000000000001");
    fs::create_dir(&epoch).unwrap();
    fs::write(epoch.join("wal_0000000000000000"), [0u8; 4096]).unwrap();
    fs::write(epoch.join("wal_0000000000000001"), []).unwrap();
    super::verify_live_epoch_sizes(&epoch, 8192, Some(4096))
        .expect("an empty file past the synced end is legal");
    let error = super::verify_live_epoch_sizes(&epoch, 8192, Some(8192 + 1))
        .expect_err("a file below the synced end is truncated");
    assert!(
        error
            .to_string()
            .contains("WAL backing file identity, size or allocation changed"),
        "{error}"
    );
}
