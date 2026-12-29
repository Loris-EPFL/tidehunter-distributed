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

mod archives;
mod crashes;
mod exports;
mod legacy;
mod markers;
mod opening;
mod protection;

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
        target: &crate::distributed::nvmeof::live_connect::LiveConnectTarget,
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
        crate::distributed::nvmeof::live_connect::write_protect_namespace(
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

impl crate::distributed::nvmeof::live_connect::WriteProtectAdmin for FakeAdminQueue<'_> {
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
