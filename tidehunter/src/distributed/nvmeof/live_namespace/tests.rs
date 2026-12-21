use super::*;
#[test]
fn production_open_rejects_regular_file() {
    let dir = tempdir::TempDir::new("live-binding").unwrap();
    let path = dir.path().join("wal");
    let file = File::create(&path).unwrap();
    file.set_len(4096).unwrap();
    let binding = LiveNamespaceBinding {
        namespace_path: path.clone(),
        transport: NvmeofTransport::Tcp,
        nqn: "nqn.2026-01.test:wal".to_owned(),
        uuid: [1; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        access: LiveNamespaceAccess::ReadWrite,
    };
    assert!(LiveNamespace::open(&binding).is_err());
    assert!(
        LiveNamespace::open_local_file(&path, 4096, 4096, LiveNamespaceAccess::ReadOnly).is_ok()
    );
    assert!(
        LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadOnly).is_err()
    );
}

#[test]
fn access_policy_keeps_kernel_protection_and_requires_host_access() {
    use LiveNamespaceAccess::{ReadOnly, ReadWrite};
    assert!(verify_access_policy(ReadOnly, true, true).is_ok());
    assert!(verify_access_policy(ReadOnly, true, false).is_err());
    assert!(verify_access_policy(ReadWrite, false, false).is_ok());
    assert!(verify_access_policy(ReadWrite, false, true).is_err());
    assert!(verify_access_policy(ReadOnly, false, true).is_err());
    assert!(verify_access_policy(ReadWrite, true, false).is_err());
    for (host_readonly, identify) in [(true, true), (false, false), (false, true)] {
        assert!(
            verify_access_policy(LiveNamespaceAccess::ReadShared, host_readonly, identify).is_ok()
        );
    }
}

/// A controller the kernel is deleting is a typed lost cause, not an identity
/// mismatch: the CI cell's namespace open saw exactly this state while the
/// node, `wwid`, `uuid` and `nsid` still matched.
#[test]
fn a_deleting_controller_is_the_typed_lost_cause() {
    let root = tempdir::TempDir::new("live-verify-state").unwrap();
    let nqn = "nqn.2026-01.test:sub";
    let nvme = root.path().join("class-nvme");
    let controller = nvme.join("nvme1");
    std::fs::create_dir_all(controller.join("nvme1n1")).unwrap();
    std::fs::write(controller.join("subsysnqn"), format!("{nqn}\n")).unwrap();
    std::fs::write(controller.join("transport"), "tcp\n").unwrap();
    std::fs::write(controller.join("state"), "deleting\n").unwrap();
    let sysfs = controller.join("nvme1n1");
    let error = verify_transport_at(
        &sysfs,
        nqn,
        NvmeofTransport::Tcp,
        &nvme,
        &root.path().join("class-nvme-subsystem"),
        ExpectedPaths::Exact(1),
    )
    .expect_err("a deleting controller cannot serve a namespace");
    assert!(
        controller_lost(&error),
        "the deleting state is the typed lost cause: {error}"
    );
    assert_eq!(
        error.kind(),
        io::ErrorKind::ConnectionAborted,
        "a lost controller is the resumable class: {error}"
    );

    // The same identity on a live controller keeps the fatal class.
    std::fs::write(controller.join("state"), "live\n").unwrap();
    std::fs::write(controller.join("subsysnqn"), "nqn.2026-01.test:other\n").unwrap();
    let error = verify_transport_at(
        &sysfs,
        nqn,
        NvmeofTransport::Tcp,
        &nvme,
        &root.path().join("class-nvme-subsystem"),
        ExpectedPaths::Exact(1),
    )
    .expect_err("a live controller with another NQN is a real mismatch");
    assert!(
        !controller_lost(&error),
        "a live identity mismatch is fatal: {error}"
    );
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);

    // A vanished controller is lost, never an identity mismatch.
    std::fs::remove_dir_all(&controller).unwrap();
    let error = verify_transport_at(
        &sysfs,
        nqn,
        NvmeofTransport::Tcp,
        &nvme,
        &root.path().join("class-nvme-subsystem"),
        ExpectedPaths::Exact(1),
    )
    .expect_err("a vanished controller cannot resolve its namespace");
    assert!(
        controller_lost(&error),
        "a vanished controller is the lost cause: {error}"
    );
}

struct SubsystemFixture {
    _root: tempdir::TempDir,
    sysfs: PathBuf,
    nvme_root: PathBuf,
    subsystem_root: PathBuf,
    nqn: String,
    controllers: Vec<PathBuf>,
}

fn subsystem_fixture(controllers: &[(&str, &str, &str)]) -> SubsystemFixture {
    let root = tempdir::TempDir::new("live-verify-subsystem").unwrap();
    let nqn = "nqn.2026-01.test:sub";
    let nvme_root = root.path().join("class-nvme");
    let subsystem_root = root.path().join("class-nvme-subsystem");
    let subsystem = subsystem_root.join("nvme-subsys0");
    std::fs::create_dir_all(&nvme_root).unwrap();
    std::fs::create_dir_all(&subsystem).unwrap();
    std::fs::write(subsystem.join("subsysnqn"), format!("{nqn}\n")).unwrap();
    let mut paths = Vec::new();
    for (name, subsysnqn, state) in controllers {
        let controller = nvme_root.join(name);
        std::fs::create_dir_all(&controller).unwrap();
        std::fs::write(controller.join("subsysnqn"), format!("{subsysnqn}\n")).unwrap();
        std::fs::write(controller.join("transport"), "tcp\n").unwrap();
        std::fs::write(controller.join("state"), format!("{state}\n")).unwrap();
        std::os::unix::fs::symlink(&controller, subsystem.join(name)).unwrap();
        paths.push(controller);
    }
    let sysfs = subsystem.join("nvme-subsys0n1");
    std::fs::create_dir_all(&sysfs).unwrap();
    SubsystemFixture {
        _root: root,
        sysfs,
        nvme_root,
        subsystem_root,
        nqn: nqn.to_owned(),
        controllers: paths,
    }
}

fn verify_fixture(fixture: &SubsystemFixture, expected: ExpectedPaths) -> io::Result<()> {
    verify_transport_at(
        &fixture.sysfs,
        &fixture.nqn,
        NvmeofTransport::Tcp,
        &fixture.nvme_root,
        &fixture.subsystem_root,
        expected,
    )
}

#[test]
fn single_path_verification_requires_exactly_one_controller() {
    let one = subsystem_fixture(&[("nvme1", "nqn.2026-01.test:sub", "live")]);
    assert!(verify_fixture(&one, ExpectedPaths::Exact(1)).is_ok());
    assert!(verify_fixture(&one, ExpectedPaths::UpTo(1)).is_ok());

    let two = subsystem_fixture(&[
        ("nvme1", "nqn.2026-01.test:sub", "live"),
        ("nvme2", "nqn.2026-01.test:sub", "live"),
    ]);
    for expected in [ExpectedPaths::Exact(1), ExpectedPaths::UpTo(1)] {
        let error = verify_fixture(&two, expected).expect_err("two controllers must fail");
        assert!(
            !controller_lost(&error),
            "an extra controller is fatal: {error}"
        );
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    let none = subsystem_fixture(&[]);
    let error = verify_fixture(&none, ExpectedPaths::Exact(1)).expect_err("no controller is lost");
    assert!(
        controller_lost(&error),
        "a missing controller is lost: {error}"
    );
}

#[test]
fn multipath_verification_checks_count_and_every_controller() {
    let one = subsystem_fixture(&[("nvme1", "nqn.2026-01.test:sub", "live")]);
    assert!(verify_fixture(&one, ExpectedPaths::UpTo(2)).is_ok());
    let error =
        verify_fixture(&one, ExpectedPaths::Exact(2)).expect_err("one of two paths is missing");
    assert!(
        controller_lost(&error),
        "a missing path is resumable: {error}"
    );

    let two = subsystem_fixture(&[
        ("nvme1", "nqn.2026-01.test:sub", "live"),
        ("nvme2", "nqn.2026-01.test:sub", "live"),
    ]);
    assert!(verify_fixture(&two, ExpectedPaths::UpTo(2)).is_ok());
    assert!(verify_fixture(&two, ExpectedPaths::Exact(2)).is_ok());

    let three = subsystem_fixture(&[
        ("nvme1", "nqn.2026-01.test:sub", "live"),
        ("nvme2", "nqn.2026-01.test:sub", "live"),
        ("nvme3", "nqn.2026-01.test:sub", "live"),
    ]);
    for expected in [ExpectedPaths::UpTo(2), ExpectedPaths::Exact(2)] {
        let error = verify_fixture(&three, expected).expect_err("a third controller must fail");
        assert!(
            !controller_lost(&error),
            "an extra controller is fatal: {error}"
        );
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    let wrong = subsystem_fixture(&[
        ("nvme1", "nqn.2026-01.test:sub", "live"),
        ("nvme2", "nqn.2026-01.test:other", "live"),
    ]);
    let error = verify_fixture(&wrong, ExpectedPaths::Exact(2))
        .expect_err("a foreign controller must fail");
    assert!(
        !controller_lost(&error),
        "a live foreign controller is fatal: {error}"
    );
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);

    let deleting = subsystem_fixture(&[
        ("nvme1", "nqn.2026-01.test:sub", "live"),
        ("nvme2", "nqn.2026-01.test:sub", "deleting"),
    ]);
    let error =
        verify_fixture(&deleting, ExpectedPaths::Exact(2)).expect_err("a deleting path is lost");
    assert!(
        controller_lost(&error),
        "a deleting path is the lost cause: {error}"
    );
    assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
}

#[test]
fn multipath_requires_a_subsystem_parent() {
    let fixture = subsystem_fixture(&[("nvme1", "nqn.2026-01.test:sub", "live")]);
    let controller_disk = fixture.controllers[0].join("nvme1n1");
    std::fs::create_dir_all(&controller_disk).unwrap();
    assert!(
        verify_transport_at(
            &controller_disk,
            &fixture.nqn,
            NvmeofTransport::Tcp,
            &fixture.nvme_root,
            &fixture.subsystem_root,
            ExpectedPaths::UpTo(2),
        )
        .is_ok()
    );
    let error = verify_transport_at(
        &controller_disk,
        &fixture.nqn,
        NvmeofTransport::Tcp,
        &fixture.nvme_root,
        &fixture.subsystem_root,
        ExpectedPaths::Exact(2),
    )
    .expect_err("a single-controller parent cannot satisfy two paths");
    assert!(controller_lost(&error));
}
