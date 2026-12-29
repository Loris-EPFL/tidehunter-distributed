use super::*;

#[test]
fn write_protect_keeps_namespace_and_marks_readonly() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let ns = f
        .configfs
        .join("subsystems")
        .join(&binding.nqn)
        .join("namespaces/1");
    manager
        .write_protect(std::slice::from_ref(&binding))
        .unwrap();
    assert_eq!(attribute(&ns.join("enable")).unwrap(), "1");
    assert_eq!(attribute(&ns.join("write_protect")).unwrap(), "1");
    assert_eq!(
        manager.sealed_file(&f.file.path).unwrap().as_ref(),
        Some(&f.file)
    );
    assert!(manager.exports.iter().all(|export| export.readonly));
    let error = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("fenced WAL cannot be exported writable again"),
        "{error}"
    );
    manager.shutdown().unwrap();
}

#[test]
fn write_protect_commissions_one_controller_per_subsystem() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let first = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let second = manager
        .export_permanent(&f.name(1), f.extra_wal("wal-1"), false)
        .unwrap();
    assert_eq!(
        first.nqn, second.nqn,
        "the two files must share one permanent export subsystem"
    );
    let nqn = second.nqn.clone();
    manager.write_protect(&[first, second]).unwrap();
    assert_eq!(
        manager.hooks.commission_groups.get(),
        1,
        "one commissioning controller serves every namespace of the subsystem"
    );
    for nsid in [1, 2] {
        let path = f
            .configfs
            .join("subsystems")
            .join(&nqn)
            .join(format!("namespaces/{nsid}/write_protect"));
        assert_eq!(
            attribute(&path).unwrap(),
            "1",
            "namespace {nsid} is write-protected"
        );
    }
    manager.shutdown().unwrap();
}

#[test]
fn write_protect_seals_only_the_named_namespaces_of_a_subsystem() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let sealed = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let second_file = f.extra_wal("wal-1");
    let writable = manager
        .export_permanent(&f.name(1), second_file.clone(), false)
        .unwrap();
    assert_eq!(
        sealed.nqn, writable.nqn,
        "both exports must share one subsystem"
    );
    manager
        .write_protect(std::slice::from_ref(&sealed))
        .unwrap();
    let subsystem = f.configfs.join("subsystems").join(&sealed.nqn);
    assert_eq!(
        attribute(&subsystem.join("namespaces/1/write_protect")).unwrap(),
        "1",
        "the sealed namespace is write-protected"
    );
    assert_eq!(
        optional_attribute(&subsystem.join("namespaces/2/write_protect")).unwrap(),
        None,
        "the writable namespace in the same subsystem stays untouched"
    );
    let again = manager
        .export_permanent(&f.name(1), second_file, false)
        .unwrap();
    assert!(
        !again.readonly,
        "an unsealed namespace in a fenced subsystem stays writable"
    );
    manager.shutdown().unwrap();
}

#[test]
fn write_protect_is_not_blocked_by_another_host_controller_on_the_subsystem() {
    // A stale coordinator keeps its controller attached to the same subsystem.
    // Configfs models each attached host as an allowed_hosts link; write
    // protection must fence the namespace through the owner's own controller
    // and must not depend on being the only controller of the subsystem.
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let subsystem = f.configfs.join("subsystems").join(&binding.nqn);
    let foreign = "nqn.2026-01.test:stale-coordinator";
    let foreign_host = f.configfs.join("hosts").join(foreign);
    fs::create_dir(&foreign_host).unwrap();
    let foreign_link = subsystem.join("allowed_hosts").join(foreign);
    symlink(&foreign_host, &foreign_link).unwrap();
    assert!(
        foreign_link.is_symlink(),
        "the fixture must present a second host on the subsystem"
    );

    manager
        .write_protect(std::slice::from_ref(&binding))
        .unwrap();

    assert_eq!(
        attribute(&subsystem.join("namespaces/1/write_protect")).unwrap(),
        "1",
        "the namespace is write-protected while another host is attached"
    );
    assert_eq!(
        manager.sealed_file(&f.file.path).unwrap().as_ref(),
        Some(&f.file),
        "write protection must leave a durable sealed marker"
    );
    assert!(
        foreign_link.is_symlink(),
        "write protection must not remove another host's controller claim"
    );
    assert_eq!(
        manager.hooks.commission_groups.get(),
        1,
        "one commissioning controller serves the subsystem"
    );
    manager.shutdown().unwrap();
}

/// A fixture with a commissioning double takes the kernel write-protect path:
/// one controller per subsystem, and per namespace the identity proof, Set
/// Features FID 0x84, and the identify read-back that proves the policy.
#[test]
fn write_protect_runs_the_admin_sequence_for_every_namespace_of_a_subsystem() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let first = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let second = manager
        .export_permanent(&f.name(1), f.extra_wal("wal-1"), false)
        .unwrap();
    assert_eq!(
        first.nqn, second.nqn,
        "the two exports must share one permanent export subsystem"
    );
    let steps = Arc::new(Mutex::new(Vec::new()));
    manager.set_commissioning_double(Box::new(FakeCommissioning::new(steps.clone())));
    manager
        .write_protect(&[first.clone(), second.clone()])
        .unwrap();
    assert_eq!(
        *steps.lock().unwrap(),
        vec![
            AdminStep::Connect {
                nqn: first.nqn.clone(),
                host: format!("{}commission", f.scope()),
            },
            AdminStep::IdentifyDescriptors { nsid: first.nsid },
            AdminStep::SetFeatures {
                nsid: first.nsid,
                fid: 0x84,
                value: 1,
            },
            AdminStep::IdentifyNamespace { nsid: first.nsid },
            AdminStep::IdentifyDescriptors { nsid: second.nsid },
            AdminStep::SetFeatures {
                nsid: second.nsid,
                fid: 0x84,
                value: 1,
            },
            AdminStep::IdentifyNamespace { nsid: second.nsid },
            AdminStep::Disconnect,
        ],
        "one commissioning controller, identity then Set Features 0x84 then the read-back, per namespace"
    );
    let subsystem = f.configfs.join("subsystems").join(&first.nqn);
    for nsid in [first.nsid, second.nsid] {
        assert_eq!(
            optional_attribute(&subsystem.join(format!("namespaces/{nsid}/write_protect")))
                .unwrap(),
            None,
            "namespace {nsid} must take the kernel path, not the fixture attribute"
        );
    }
    assert_eq!(
        manager.stats.write_protect_successes, 1,
        "the kernel path records its own success"
    );
    assert_eq!(
        manager.sealed_file(&f.file.path).unwrap(),
        Some(f.file.clone()),
        "write protection must leave a durable sealed marker"
    );
    let error = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("fenced WAL cannot be exported writable again"),
        "{error}"
    );
    manager.shutdown().unwrap();
}

/// A rejected connect (the target answers `EIO` when it cannot allocate a
/// queue) is made again, and the protection is then applied and read back.
#[test]
fn write_protect_connects_again_after_rejected_connects() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let steps = Arc::new(Mutex::new(Vec::new()));
    let mut fake = FakeCommissioning::new(steps.clone());
    fake.refusals = (
        || {
            crate::distributed::nvmeof::live_connect::definitive_rejection_of_errno_for_test(
                libc::EIO,
            )
        },
        3,
    );
    manager.set_commissioning_double(Box::new(fake));
    manager
        .write_protect(std::slice::from_ref(&binding))
        .unwrap();
    let steps = steps.lock().unwrap();
    let connects = steps
        .iter()
        .filter(|step| matches!(step, AdminStep::Connect { .. }))
        .count();
    assert_eq!(
        connects, 4,
        "three rejections, then one controller: {steps:?}"
    );
    assert!(
        steps.contains(&AdminStep::SetFeatures {
            nsid: binding.nsid,
            fid: 0x84,
            value: 1,
        }),
        "{steps:?}"
    );
    assert_eq!(
        manager.sealed_file(&f.file.path).unwrap(),
        Some(f.file.clone()),
        "write protection must leave a durable sealed marker"
    );
    assert_eq!(manager.poisoned, None, "nothing failed for good");
    manager.shutdown().unwrap();
}

/// An errno that cannot pass by itself stops the target at the first attempt.
#[test]
fn write_protect_does_not_retry_an_invalid_connect() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let steps = Arc::new(Mutex::new(Vec::new()));
    let mut fake = FakeCommissioning::new(steps.clone());
    fake.refusals = (
        || {
            crate::distributed::nvmeof::live_connect::definitive_rejection_of_errno_for_test(
                libc::EINVAL,
            )
        },
        1,
    );
    manager.set_commissioning_double(Box::new(fake));
    manager
        .write_protect(std::slice::from_ref(&binding))
        .unwrap_err();
    assert_eq!(steps.lock().unwrap().len(), 1, "one connect only");
    assert!(manager.poisoned.is_some());
}

/// The same `EIO` without the proof that no controller exists is not tried
/// again: a second connect could meet the first one's controller.
#[test]
fn write_protect_does_not_retry_a_connect_without_proof_of_absence() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let steps = Arc::new(Mutex::new(Vec::new()));
    let mut fake = FakeCommissioning::new(steps.clone());
    fake.refusals = (
        crate::distributed::nvmeof::live_connect::ambiguous_rejection_for_test,
        1,
    );
    manager.set_commissioning_double(Box::new(fake));
    let error = manager
        .write_protect(std::slice::from_ref(&binding))
        .unwrap_err();
    assert!(error.to_string().contains("ambiguous"), "{error}");
    assert_eq!(steps.lock().unwrap().len(), 1, "one connect only");
    assert!(manager.poisoned.is_some());
}

/// A device that accepts Set Features 0x84 without applying it fails the fence:
/// the identify read-back (byte 99 bit 0) is what proves the policy.
#[test]
fn write_protect_fails_when_the_device_did_not_apply_the_policy() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let steps = Arc::new(Mutex::new(Vec::new()));
    let mut fake = FakeCommissioning::new(steps.clone());
    fake.applies = false;
    manager.set_commissioning_double(Box::new(fake));
    let error = manager
        .write_protect(std::slice::from_ref(&binding))
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "namespace write protection not applied",
        "an unapplied policy must fail the fence"
    );
    assert_eq!(
        *steps.lock().unwrap(),
        vec![
            AdminStep::Connect {
                nqn: binding.nqn.clone(),
                host: format!("{}commission", f.scope()),
            },
            AdminStep::IdentifyDescriptors { nsid: binding.nsid },
            AdminStep::SetFeatures {
                nsid: binding.nsid,
                fid: 0x84,
                value: 1,
            },
            AdminStep::IdentifyNamespace { nsid: binding.nsid },
            AdminStep::Disconnect,
        ],
        "the failed fence still proves identity, sets the feature once, and reads back"
    );
    assert!(
        manager.poisoned.is_some(),
        "a failed fence quarantines the manager"
    );
    assert_eq!(
        manager.sealed_file(&f.file.path).unwrap(),
        None,
        "a namespace that was not fenced keeps no sealed marker"
    );
    assert!(
        manager.exports.iter().all(|export| !export.readonly),
        "a failed fence must not mark the export read-only"
    );
}

/// The identity proof comes before Set Features: a namespace whose UUID
/// descriptor names another namespace is refused without a write.
#[test]
fn write_protect_refuses_a_namespace_whose_identify_uuids_differ() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let steps = Arc::new(Mutex::new(Vec::new()));
    let mut fake = FakeCommissioning::new(steps.clone());
    fake.reported_uuid = Some([0x5a; 16]);
    manager.set_commissioning_double(Box::new(fake));
    let error = manager
        .write_protect(std::slice::from_ref(&binding))
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "namespace identify UUID mismatch",
        "a foreign nsid must be refused"
    );
    assert_eq!(
        *steps.lock().unwrap(),
        vec![
            AdminStep::Connect {
                nqn: binding.nqn.clone(),
                host: format!("{}commission", f.scope()),
            },
            AdminStep::IdentifyDescriptors { nsid: binding.nsid },
            AdminStep::Disconnect,
        ],
        "Set Features must not be issued before the namespace identity is proven"
    );
}

/// A controller that refuses the write protection, after which every configfs
/// change fails too.
struct RefusingProtect(Arc<std::sync::atomic::AtomicBool>);

impl super::CommissioningDouble for RefusingProtect {
    fn connect(
        &mut self,
        _target: &crate::distributed::nvmeof::live_connect::LiveConnectTarget,
        _host_nqn: &str,
        _deadline: std::time::Instant,
    ) -> io::Result<()> {
        Ok(())
    }
    fn set_read_only_member(
        &mut self,
        _nsid: u32,
        _uuid: [u8; 16],
        _deadline: std::time::Instant,
    ) -> io::Result<()> {
        self.0.store(true, AtomicOrdering::Relaxed);
        Err(io::Error::other("protection refused"))
    }
    fn disconnect(&mut self, _deadline: std::time::Instant) -> io::Result<()> {
        Ok(())
    }
}

/// The unlink that follows a failed commissioning can fail as well. The
/// reported and quarantining error stays the commissioning's.
#[test]
fn a_failed_unlink_does_not_hide_why_write_protect_failed() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let broken = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fail = broken.clone();
    manager.set_configfs_hook(Box::new(move |_| {
        if fail.load(AtomicOrdering::Relaxed) {
            Err(io::Error::other("unlink failed"))
        } else {
            Ok(())
        }
    }));
    manager.set_commissioning_double(Box::new(RefusingProtect(broken)));
    let error = manager
        .write_protect(std::slice::from_ref(&binding))
        .unwrap_err();
    assert_eq!(error.to_string(), "protection refused");
}
