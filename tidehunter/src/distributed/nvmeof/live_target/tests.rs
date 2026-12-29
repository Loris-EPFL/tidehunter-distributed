//! These tests exercise the configfs ownership and recovery state machine only;
//! ordinary files are not evidence that a kernel nvmet namespace drains target
//! I/O.
use super::hooks::FAIL_MARKED_SYNC;
use super::*;
use crate::distributed::tcp::host_identity::effective_host_nqn;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::time::{Duration, Instant};
use tempdir::TempDir;

mod legacy;

impl LiveTargetManager {
    /// Seal and remove one export. The subsystem goes with its last namespace.
    pub(crate) fn revoke(&mut self, binding: &LiveTargetBinding) -> io::Result<()> {
        self.revoke_all(&[binding])
    }

    /// Test shorthand for the archive open's unpublish and deferred teardown.
    fn revoke_except_subsystems(&mut self, keep_nqns: &[String]) -> io::Result<()> {
        let old = self.owned_subsystem_nqns_except(keep_nqns)?;
        self.revoke_subsystems(&old)
    }
}

fn wal(database: [u8; 16], partition: u32) -> (LiveTargetConfig, PathBuf) {
    let state = PathBuf::from(format!("state-{}-{partition}", uuid(database)));
    (
        LiveTargetConfig {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: NvmeofTransport::Tcp,
            host_nqn: effective_host_nqn(&database, partition),
            port_id: 42,
            state_dir: state,
            commissioning_port_id: 43,
            commissioning_service: 4421,
        },
        PathBuf::from("unused"),
    )
}

/// Liveness bound for a forked child of another case to reach `exec` and drop
/// its inherited copies of this case's scope-lock descriptor. Never a latency
/// premise: the wait follows the observable event (the scope becomes free).
const REOPEN_AFTER_DROP_BOUND: Duration = Duration::from_secs(30);

/// Reopen a fixture whose manager was dropped.
///
/// The tests in this binary run in one process, and other cases in the same
/// process spawn subprocesses. Between `fork` and `exec` the child holds a
/// copy of every descriptor, including a live target's scope-lock descriptor,
/// and `flock` is released only when the last descriptor of the open file
/// description closes. A scope that was just dropped can therefore still be
/// locked for the child's fork-to-exec window. That is the only way a scope
/// this process stopped owning can refuse this process's own reopen, so the
/// transient scope refusal is retried under `REOPEN_AFTER_DROP_BOUND`; every
/// other error, and the same lock held by a live manager, is returned at once.
fn reopen_after_drop(
    f: &Fixture,
    identity: Option<LiveTargetIdentity>,
) -> io::Result<LiveTargetManager> {
    let deadline = Instant::now() + REOPEN_AFTER_DROP_BOUND;
    loop {
        let opened = match identity {
            Some(identity) => f.open_existing(identity),
            None => f.open(),
        };
        match opened {
            Err(error)
                if error.kind() == io::ErrorKind::AlreadyExists
                    && error
                        .to_string()
                        .contains("another live target owns configfs scope")
                    && Instant::now() < deadline =>
            {
                std::thread::yield_now();
            }
            opened => return opened,
        }
    }
}

struct Fixture {
    _tmp: TempDir,
    configfs: PathBuf,
    config: LiveTargetConfig,
    file: LiveFileIdentity,
}
impl Fixture {
    fn new() -> Self {
        Self::with_identity([1; 16], 0)
    }
    fn with_identity(database: [u8; 16], partition: u32) -> Self {
        let tmp = TempDir::new("live-target").unwrap();
        let mut config = wal(database, partition).0;
        config.state_dir = tmp.path().join("state");
        let configfs = tmp.path().join("configfs");
        fs::create_dir(&config.state_dir).unwrap();
        fs::create_dir(&configfs).unwrap();
        for dir in ["hosts", "ports", "subsystems"] {
            fs::create_dir(configfs.join(dir)).unwrap();
        }
        let path = tmp.path().join("wal");
        fs::write(&path, vec![7u8; 4096]).unwrap();
        let m = fs::metadata(&path).unwrap();
        let file = LiveFileIdentity {
            path,
            device: m.dev(),
            inode: m.ino(),
            bytes: m.len(),
            block_size: 4096,
        };
        Self {
            _tmp: tmp,
            configfs,
            config,
            file,
        }
    }
    fn open(&self) -> io::Result<LiveTargetManager> {
        LiveTargetManager::open_inner(
            self.config.clone(),
            self.configfs.clone(),
            true,
            None,
            hooks::Hooks::default(),
        )
    }
    fn open_with(&self, hook: ConfigfsHook) -> io::Result<LiveTargetManager> {
        LiveTargetManager::open_inner(
            self.config.clone(),
            self.configfs.clone(),
            true,
            None,
            hooks::Hooks::with_configfs_hook(hook),
        )
    }
    fn open_existing(&self, identity: LiveTargetIdentity) -> io::Result<LiveTargetManager> {
        LiveTargetManager::open_inner(
            self.config.clone(),
            self.configfs.clone(),
            true,
            Some(identity),
            hooks::Hooks::default(),
        )
    }
    fn scope(&self) -> String {
        owner_scope(&self.config.host_nqn).unwrap().to_owned()
    }
    fn extra_wal(&self, name: &str) -> LiveFileIdentity {
        let path = self._tmp.path().join(name);
        fs::write(&path, [9; 4096]).unwrap();
        let metadata = fs::metadata(&path).unwrap();
        LiveFileIdentity {
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
            bytes: metadata.len(),
            block_size: 4096,
        }
    }
    fn name(&self, file_index: u64) -> super::super::live_storage::WalExportName {
        super::super::live_storage::wal_export_name(1024, [1; 16], 0, 1, file_index)
    }
}

/// Every subsystem directory whose name belongs to this fixture's scope.
fn owned_subsystems(f: &Fixture) -> Vec<PathBuf> {
    let prefix = format!("{}sub-", f.scope());
    let mut owned = Vec::new();
    for entry in fs::read_dir(f.configfs.join("subsystems")).unwrap() {
        let entry = entry.unwrap();
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(&prefix))
        {
            owned.push(entry.path());
        }
    }
    owned
}

/// WAL identities of every namespace that is enabled right now.
fn enabled_files(f: &Fixture) -> Vec<LiveFileIdentity> {
    let mut files = Vec::new();
    for sub in owned_subsystems(f) {
        let Ok(entries) = fs::read_dir(sub.join("namespaces")) else {
            continue;
        };
        for entry in entries {
            let ns = entry.unwrap().path();
            if optional_attribute(&ns.join("enable"))
                .ok()
                .flatten()
                .as_deref()
                != Some("1")
            {
                continue;
            }
            let Some(path) = optional_attribute(&ns.join("device_path"))
                .ok()
                .flatten()
                .filter(|path| !path.is_empty())
            else {
                continue;
            };
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            files.push(LiveFileIdentity {
                path: PathBuf::from(path),
                device: meta.dev(),
                inode: meta.ino(),
                bytes: meta.len(),
                block_size: 4096,
            });
        }
    }
    files
}

/// Count hook calls of one operation, then fail at each call in turn.
fn fail_at(target: usize) -> ConfigfsHook {
    let mut seen = 0usize;
    let mut crashed = false;
    Box::new(move |_index| {
        if crashed {
            return Err(io::Error::other("configfs mutation after injected crash"));
        }
        let current = seen;
        seen += 1;
        if current == target {
            crashed = true;
            return Err(io::Error::other("injected crash"));
        }
        Ok(())
    })
}
fn counting_hook(count: Arc<AtomicUsize>) -> ConfigfsHook {
    Box::new(move |_index| {
        count.fetch_add(1, AtomicOrdering::Relaxed);
        Ok(())
    })
}

/// Reopen after a crash: it must always succeed, remove every owned object,
/// seal every listed file, and refuse to export such a file writable again.
fn assert_recovery(f: &Fixture, identity: Option<LiveTargetIdentity>, sealed: &[LiveFileIdentity]) {
    let mut reopened = reopen_after_drop(f, identity).unwrap();
    assert!(
        owned_subsystems(f).is_empty(),
        "owned subsystems remained after recovery"
    );
    for (index, file) in sealed.iter().enumerate() {
        assert_eq!(
            reopened.sealed_file(&file.path).unwrap().as_ref(),
            Some(file),
            "file {} has no sealed marker",
            file.path.display()
        );
        let error = reopened
            .export_permanent(&f.name(index as u64), file.clone(), false)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("fenced WAL cannot be exported writable again"),
            "writable re-export error was {error}"
        );
    }
    let fresh = f.extra_wal("wal-after-crash");
    assert!(
        !reopened
            .export_permanent(&f.name(999), fresh, false)
            .unwrap()
            .readonly
    );
    reopened.shutdown().unwrap();
    for top in ["hosts", "ports", "subsystems"] {
        assert_eq!(
            fs::read_dir(f.configfs.join(top)).unwrap().count(),
            0,
            "{top} was not empty after shutdown"
        );
    }
}

/// Run `operation` once to count its configfs steps, then crash it at every
/// step in a fresh fixture and check recovery.
fn crash_cuts(
    prepare: fn(&Fixture, &mut LiveTargetManager) -> Prepared,
    operation: fn(&Fixture, &mut LiveTargetManager, &Prepared) -> io::Result<()>,
) {
    let steps = {
        let f = Fixture::new();
        let mut manager = f.open().unwrap();
        let prepared = prepare(&f, &mut manager);
        let count = Arc::new(AtomicUsize::new(0));
        manager.set_configfs_hook(counting_hook(count.clone()));
        operation(&f, &mut manager, &prepared).unwrap();
        count.load(AtomicOrdering::Relaxed)
    };
    assert!(steps > 0, "operation mutated no configfs object");
    for step in 0..steps {
        let f = Fixture::new();
        let mut manager = f.open().unwrap();
        let identity = manager.identity().unwrap();
        let prepared = prepare(&f, &mut manager);
        manager.set_configfs_hook(fail_at(step));
        assert!(
            operation(&f, &mut manager, &prepared).is_err(),
            "step {step} did not reach the injected crash"
        );
        let mut sealed = enabled_files(&f);
        // A prepared writable export must stay sealed even when the cut
        // disabled or removed its namespace; a read-only export never held a
        // writable capability and needs no marker.
        for (binding, file) in prepared.bindings.iter().zip(&prepared.files) {
            if !binding.readonly && !sealed.contains(file) {
                sealed.push(file.clone());
            }
        }
        drop(manager);
        assert_recovery(&f, Some(identity), &sealed);
    }
}

fn nothing(_: &Fixture, _: &mut LiveTargetManager) -> Prepared {
    Prepared {
        bindings: Vec::new(),
        files: Vec::new(),
    }
}

fn writable(f: &Fixture, manager: &mut LiveTargetManager) -> Prepared {
    let binding = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    Prepared {
        bindings: vec![binding],
        files: vec![f.file.clone()],
    }
}

fn writable_and_readonly(f: &Fixture, manager: &mut LiveTargetManager) -> Prepared {
    let readonly = f.extra_wal("wal-readonly");
    let first = manager
        .export_permanent(&f.name(0), f.file.clone(), false)
        .unwrap();
    let second = manager
        .export_permanent(&f.name(1), readonly.clone(), true)
        .unwrap();
    Prepared {
        bindings: vec![first, second],
        files: vec![f.file.clone(), readonly],
    }
}

/// Bindings and file identities a scenario created before its crash window.
struct Prepared {
    bindings: Vec<LiveTargetBinding>,
    files: Vec<LiveFileIdentity>,
}

#[test]
fn commissioning_host_is_a_valid_initiator_nqn() {
    let f = Fixture::new();
    let mut manager = f.open().unwrap();
    let host = manager.commissioning_host();
    assert!(
        super::super::live_connect::valid_nqn(&host),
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
    let mut reopened = f.open().unwrap();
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
    let mut reopened = f
        .open_existing(identity)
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
    assert_eq!(manager.stats().unwrap().namespaces_exposed, 2);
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

/// One step the fake commissioning controller observed, in order.
#[derive(Clone, Debug, Eq, PartialEq)]
enum AdminStep {
    Connect { nqn: String, host: String },
    IdentifyDescriptors { nsid: u32 },
    SetFeatures { nsid: u32, fid: u32, value: u32 },
    IdentifyNamespace { nsid: u32 },
    Disconnect,
}

/// Commissioning controller double: it answers one subsystem's admin queue the
/// way the kernel target does and records each command, so the write-protect
/// sequence runs without root or a real controller. It applies the policy only
/// for Set Features FID 0x84 with value 1, and its Identify Namespace reports
/// the resulting bit.
struct FakeCommissioning {
    steps: Arc<Mutex<Vec<AdminStep>>>,
    /// The namespace the admin queue answers for.
    namespace: [u8; 16],
    /// The UUID the target reports; `None` reports the requested one, so a
    /// mismatch models an nsid that belongs to another namespace.
    reported_uuid: Option<[u8; 16]>,
    /// Whether the device applies Set Features 0x84. `false` models a device
    /// that accepted the command and did not apply the policy.
    applies: bool,
    policy: bool,
    /// The error and count of the connects that fail first.
    refusals: (fn() -> io::Error, u32),
}

impl FakeCommissioning {
    fn new(steps: Arc<Mutex<Vec<AdminStep>>>) -> Self {
        Self {
            steps,
            namespace: [0; 16],
            reported_uuid: None,
            applies: true,
            policy: false,
            refusals: (|| io::Error::other("no refusal"), 0),
        }
    }
}

impl super::CommissioningDouble for FakeCommissioning {
    fn connect(
        &mut self,
        target: &super::super::live_connect::LiveConnectTarget,
        host_nqn: &str,
        _deadline: std::time::Instant,
    ) -> io::Result<()> {
        self.steps.lock().unwrap().push(AdminStep::Connect {
            nqn: target.nqn.clone(),
            host: host_nqn.to_owned(),
        });
        let (refusal, left) = &mut self.refusals;
        if *left > 0 {
            *left -= 1;
            return Err(refusal());
        }
        Ok(())
    }

    fn set_read_only_member(
        &mut self,
        nsid: u32,
        uuid: [u8; 16],
        deadline: std::time::Instant,
    ) -> io::Result<()> {
        self.namespace = uuid;
        super::super::live_connect::write_protect_namespace(
            &mut FakeAdminQueue { fake: self },
            nsid,
            uuid,
            deadline,
        )
    }

    fn disconnect(&mut self, _deadline: std::time::Instant) -> io::Result<()> {
        self.steps.lock().unwrap().push(AdminStep::Disconnect);
        Ok(())
    }
}

/// The fake's admin queue: one command is one recorded step.
struct FakeAdminQueue<'a> {
    fake: &'a mut FakeCommissioning,
}

impl super::super::live_connect::WriteProtectAdmin for FakeAdminQueue<'_> {
    fn identify(
        &mut self,
        nsid: u32,
        cns: u32,
        _deadline: std::time::Instant,
    ) -> io::Result<[u8; 4096]> {
        let mut buffer = [0u8; 4096];
        let mut steps = self.fake.steps.lock().unwrap();
        if cns == 0x03 {
            steps.push(AdminStep::IdentifyDescriptors { nsid });
            buffer[0] = 0x03;
            buffer[1] = 16;
            let uuid = self.fake.reported_uuid.unwrap_or(self.fake.namespace);
            buffer[4..20].copy_from_slice(&uuid);
        } else {
            steps.push(AdminStep::IdentifyNamespace { nsid });
            if self.fake.policy {
                buffer[99] |= 1;
            }
        }
        Ok(buffer)
    }

    fn set_features(
        &mut self,
        nsid: u32,
        fid: u32,
        value: u32,
        _deadline: std::time::Instant,
    ) -> io::Result<()> {
        self.fake
            .steps
            .lock()
            .unwrap()
            .push(AdminStep::SetFeatures { nsid, fid, value });
        if self.fake.applies && fid == 0x84 && value == 1 {
            self.fake.policy = true;
        }
        Ok(())
    }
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
        || super::super::live_connect::definitive_rejection_of_errno_for_test(libc::EIO),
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
        || super::super::live_connect::definitive_rejection_of_errno_for_test(libc::EINVAL),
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
    fake.refusals = (super::super::live_connect::ambiguous_rejection_for_test, 1);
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
    let mut reopened = f.open().unwrap();
    assert!(!namespace.exists());
    assert!(reopened.sealed_file(&f.file.path).unwrap().is_some());
    reopened.shutdown().unwrap();
}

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

fn archive_items(
    f: &Fixture,
) -> Vec<(super::super::live_storage::WalExportName, LiveFileIdentity)> {
    let second = f.extra_wal("wal-archive-1");
    archive_items_for_epoch(f, 2, &second)
}

fn archive_items_for_epoch(
    f: &Fixture,
    epoch: u64,
    second: &LiveFileIdentity,
) -> Vec<(super::super::live_storage::WalExportName, LiveFileIdentity)> {
    let names = [
        super::super::live_storage::archive_export_name([1; 16], 0, epoch, 0, 0, 1, 0),
        super::super::live_storage::archive_export_name([1; 16], 0, epoch, 0, 1, 1, 1),
    ];
    vec![
        (names[0].clone(), f.file.clone()),
        (names[1].clone(), second.clone()),
    ]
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
    let _manager = f.open().unwrap();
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
