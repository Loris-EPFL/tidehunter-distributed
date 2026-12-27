//! Kernel proof that NVMe namespace write protection (Set Features FID 0x84)
//! stops a remote controller from writing a permanent export, while the
//! owner's export and sealed marker stay in place.
//!
//! Ignored by default: it needs root, `nvmet`, `nvmet-tcp`, `nvme-tcp`, a
//! mounted configfs and a loopback listener. CI runs it in the kernel proof
//! job. The fixture is a real configfs target, never the ordinary-file model.
// nvmet is a Linux kernel target.
#![cfg(target_os = "linux")]

use super::live_connect::{LiveConnectTarget, LiveConnectionRegistry, RegistryMode};
#[cfg(target_os = "linux")]
use super::live_connect::{
    LiveController, delete_keep_alive_tmo, get_keep_alive_timer, set_keep_alive_timer_for_test,
};
use super::live_namespace::LiveNamespaceAccess;
use super::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
use super::live_target::{LiveFileIdentity, LiveTargetManager};
use super::{LiveTargetConfig, NvmeofTransport};
use crate::distributed::tcp::host_identity::{NQN_PREFIX, effective_host_nqn, subsystem_scope};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(target_os = "linux")]
use super::live_connect::tests::{kernel_log, write_kernel_log};

const NVMET: &str = "/sys/kernel/config/nvmet";

/// One block aligned for direct I/O.
#[repr(C, align(4096))]
struct DirectBlock([u8; 4096]);

fn write_block(path: &Path, fill: u8) -> io::Result<()> {
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    file.write_all_at(&[fill; 4096], 0)?;
    file.sync_all()
}

fn read_block(path: &Path) -> io::Result<[u8; 4096]> {
    let file = File::open(path)?;
    let mut block = [0; 4096];
    file.read_exact_at(&mut block, 0)?;
    Ok(block)
}

#[test]
#[ignore = "needs root and nvmet-tcp"]
fn write_protect_blocks_a_remote_write_and_keeps_the_export() {
    let root = PathBuf::from(format!("/run/tidehunter-kernel-wp-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .expect("create kernel write-protect root");
    let state = root.join("state");
    let registry = root.join("registry");
    let wal = root.join("wal");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&state)
        .expect("create target state directory");
    fs::write(&wal, [0u8; 4096]).expect("create WAL file");
    let metadata = fs::metadata(&wal).expect("stat WAL file");
    let file = LiveFileIdentity {
        path: wal.clone(),
        device: metadata.dev(),
        inode: metadata.ino(),
        bytes: metadata.len(),
        block_size: 4096,
    };
    let database = [11; 16];
    let partition = 0;
    let service = 5_000 + u16::try_from(std::process::id() % 1_000).expect("port range");
    let config = LiveTargetConfig {
        address: "127.0.0.1".into(),
        service,
        transport: NvmeofTransport::Tcp,
        host_nqn: effective_host_nqn(&database, partition),
        port_id: 42,
        state_dir: state,
        commissioning_port_id: 43,
        commissioning_service: service + 1,
    };
    let mut manager = LiveTargetManager::open(config.clone()).expect("open the kernel target");
    let name = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 1, 0);
    let binding = manager
        .export_permanent(&name, file.clone(), false)
        .expect("export the permanent writable namespace");
    let target = LiveConnectTarget {
        nqn: binding.nqn.clone(),
        uuid: binding.uuid,
        nsid: binding.nsid,
        bytes: binding.bytes,
        block_size: binding.block_size,
        address: binding.address.clone(),
        service: binding.service,
        transport: binding.transport,
        geometry: Default::default(),
    };
    let connections = LiveConnectionRegistry::open(&registry, RegistryMode::Adopt)
        .expect("open controller registry");
    let deadline = Instant::now() + Duration::from_secs(20);
    let (mut controller, namespace) = connections
        .connect(
            &target,
            &config.host_nqn,
            rand::random::<[u8; 16]>(),
            LiveNamespaceAccess::ReadWrite,
            // An admin-only proof owns no namespace I/O; never adopt another
            // process's controller.
            Some([1; 16]),
            deadline,
        )
        .expect("connect a remote controller");
    let namespace_path = namespace.namespace_path.clone();
    drop(namespace);
    write_block(&namespace_path, 0xab).expect("write before write protection");

    manager
        .write_protect(std::slice::from_ref(&binding))
        .expect("write-protect the namespace");
    assert!(
        write_block(&namespace_path, 0xcd).is_err(),
        "a write-protected namespace accepted a remote write"
    );
    let block = read_block(&namespace_path).expect("read the protected block");
    assert_eq!(
        &block[..16],
        &[0xab; 16],
        "the protected namespace lost the last durable bytes"
    );
    assert_eq!(
        manager
            .sealed_file(&wal)
            .expect("read sealed marker")
            .as_ref(),
        Some(&file),
        "write protection must leave a durable sealed marker"
    );
    // A fence drains the namespace by disabling and enabling it. The kernel
    // must keep the protection across that, also for a controller that
    // connects afterwards. A file an attached host holds open reads the same
    // bytes or fails. Direct I/O: a page-cache read would not reach the target.
    let held = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(&namespace_path)
        .expect("open the namespace for reading before the drain");
    manager
        .drain(std::slice::from_ref(&binding))
        .expect("drain the protected namespace under an attached controller");
    // The host handles the namespace-changed event on its own work queue and
    // gives no signal to wait on. A scan that runs between the disable and the
    // enable removes the disk, and the open file then ends (capacity 0) or
    // fails with EIO.
    std::thread::sleep(Duration::from_secs(1));
    let mut block = Box::new(DirectBlock([0; 4096]));
    match held.read_exact_at(&mut block.0, 0) {
        Ok(()) => assert_eq!(
            &block.0[..16],
            &[0xab; 16],
            "the open file read other bytes after the drain"
        ),
        Err(error) => assert!(
            error.kind() == std::io::ErrorKind::UnexpectedEof
                || error.raw_os_error() == Some(libc::EIO),
            "read through the file opened before the drain: {error}"
        ),
    }
    drop(held);
    controller
        .disconnect(Instant::now() + Duration::from_secs(20))
        .expect("disconnect the remote controller");
    // A shared descriptor checks nothing about writability, so the write below
    // shows what the target enforces.
    let (mut controller, namespace) = connections
        .connect(
            &target,
            &config.host_nqn,
            rand::random::<[u8; 16]>(),
            LiveNamespaceAccess::ReadShared,
            Some([2; 16]),
            Instant::now() + Duration::from_secs(20),
        )
        .expect("connect after the drain");
    let drained_path = namespace.namespace_path.clone();
    drop(namespace);
    assert!(
        write_block(&drained_path, 0xef).is_err(),
        "a drained namespace lost its write protection"
    );
    assert_eq!(
        &read_block(&drained_path).expect("read after the drain")[..16],
        &[0xab; 16],
        "the drained namespace lost the last durable bytes"
    );
    controller
        .disconnect(Instant::now() + Duration::from_secs(20))
        .expect("disconnect the second controller");
    manager.shutdown().expect("shut the target down");

    let scope = format!("{NQN_PREFIX}{}", subsystem_scope(&database, partition));
    let prefix = format!("{scope}sub-");
    for entry in fs::read_dir(format!("{NVMET}/subsystems")).expect("list subsystems") {
        let entry = entry.expect("subsystem entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        assert!(
            !name.starts_with(&prefix),
            "shutdown left owned subsystem {name}"
        );
    }
    for host in [config.host_nqn.clone(), format!("{scope}commission")] {
        assert!(
            !Path::new(&format!("{NVMET}/hosts/{host}")).exists(),
            "shutdown left owned host {host}"
        );
    }
    for port in [config.port_id, config.commissioning_port_id] {
        assert!(
            !Path::new(&format!("{NVMET}/ports/{port}")).exists(),
            "shutdown left owned port {port}"
        );
    }
    fs::remove_dir_all(&root).expect("remove the kernel write-protect root");
}

/// Owns the kernel delete fixture resources and tears them down on unwind.
#[cfg(target_os = "linux")]
struct KernelDeleteFixture {
    root: PathBuf,
    /// The first exported namespace and the host NQN that connects to it.
    target: LiveConnectTarget,
    host_nqn: String,
    manager: Option<LiveTargetManager>,
    connections: Option<LiveConnectionRegistry>,
    controller: Option<LiveController>,
}

#[cfg(target_os = "linux")]
impl KernelDeleteFixture {
    fn controller(&mut self) -> &mut LiveController {
        self.controller.as_mut().expect("controller")
    }

    fn finish(&mut self) -> io::Result<()> {
        if let Some(mut controller) = self.controller.take() {
            controller.disconnect(Instant::now() + Duration::from_secs(20))?;
        }
        drop(self.connections.take());
        if let Some(mut manager) = self.manager.take() {
            manager.shutdown()?;
        }
        if self.root.exists() {
            fs::remove_dir_all(&self.root)?;
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
impl Drop for KernelDeleteFixture {
    fn drop(&mut self) {
        if let Some(mut controller) = self.controller.take() {
            let _ = controller.disconnect(Instant::now() + Duration::from_secs(20));
        }
        drop(self.connections.take());
        if let Some(mut manager) = self.manager.take() {
            let _ = manager.shutdown();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Exports `namespaces` permanent namespaces on one controller and connects
/// the engine to it. The fixture owns and cleans up the target resources.
#[cfg(target_os = "linux")]
fn many_namespace_fixture(
    tag: &str,
    database: [u8; 16],
    namespaces: u64,
    port_id: u16,
    commissioning_port_id: u16,
) -> KernelDeleteFixture {
    let root = PathBuf::from(format!(
        "/run/tidehunter-kernel-delete-{tag}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .expect("create kernel delete root");
    let state = root.join("state");
    let registry = root.join("registry");
    let wal_dir = root.join("wal");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&state)
        .expect("create target state directory");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&wal_dir)
        .expect("create WAL directory");
    let partition = 0;
    let service = 5_000
        + u16::try_from(
            (std::process::id() + u32::try_from(tag.len()).expect("tag length")) % 1_000,
        )
        .expect("port range");
    let config = LiveTargetConfig {
        address: "127.0.0.1".into(),
        service,
        transport: NvmeofTransport::Tcp,
        host_nqn: effective_host_nqn(&database, partition),
        port_id,
        state_dir: state,
        commissioning_port_id,
        commissioning_service: service + 1,
    };
    let mut manager = LiveTargetManager::open(config.clone()).expect("open the kernel target");
    let mut first_binding = None;
    for index in 0..namespaces {
        let wal = wal_dir.join(format!("wal_{index}"));
        fs::write(&wal, [0u8; 4096]).expect("create WAL file");
        let metadata = fs::metadata(&wal).expect("stat WAL file");
        let file = LiveFileIdentity {
            path: wal,
            device: metadata.dev(),
            inode: metadata.ino(),
            bytes: metadata.len(),
            block_size: 4096,
        };
        let name = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 1, index);
        let binding = manager
            .export_permanent(&name, file, false)
            .expect("export a permanent namespace");
        if first_binding.is_none() {
            first_binding = Some(binding);
        }
    }
    let binding = first_binding.expect("at least one exported namespace");
    let target = LiveConnectTarget {
        nqn: binding.nqn.clone(),
        uuid: binding.uuid,
        nsid: binding.nsid,
        bytes: binding.bytes,
        block_size: binding.block_size,
        address: binding.address.clone(),
        service: binding.service,
        transport: binding.transport,
        geometry: Default::default(),
    };
    let connections = LiveConnectionRegistry::open(&registry, RegistryMode::Adopt)
        .expect("open controller registry");
    let connect_deadline = Instant::now() + Duration::from_secs(180);
    let (controller, namespace) = connections
        .connect(
            &target,
            &config.host_nqn,
            rand::random::<[u8; 16]>(),
            LiveNamespaceAccess::ReadWrite,
            Some([3; 16]),
            connect_deadline,
        )
        .expect("connect a remote controller");
    drop(namespace);
    let expected = u32::try_from(namespaces).expect("namespace count fits in u32");
    let count_deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let visible = controller
            .namespace_count_for_test()
            .expect("count controller namespaces");
        if visible == expected {
            break;
        }
        assert!(
            Instant::now() < count_deadline,
            "controller exposes {visible} of {expected} namespaces before the delete proof deadline"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    KernelDeleteFixture {
        root,
        target,
        host_nqn: config.host_nqn.clone(),
        manager: Some(manager),
        connections: Some(connections),
        controller: Some(controller),
    }
}

/// The archive open cuts old subsystems off by removing their port links and
/// tears them down later: the kernel must delete an attached controller when
/// the link goes.
#[test]
#[cfg(target_os = "linux")]
#[ignore = "needs root and nvmet-tcp"]
fn removing_the_port_link_deletes_an_attached_controller() {
    let mut fixture = many_namespace_fixture("unpublish", [15; 16], 1, 42, 43);
    let nqn = fixture.target.nqn.clone();
    fixture
        .manager
        .as_mut()
        .expect("target manager")
        .unpublish_subsystems(std::slice::from_ref(&nqn))
        .expect("remove the port links");
    let deadline = Instant::now() + Duration::from_secs(30);
    while fixture
        .controller()
        .namespace_count_for_test()
        .is_ok_and(|count| count != 0)
    {
        assert!(
            Instant::now() < deadline,
            "the controller outlived its port link"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    fixture.controller = None;
    fixture.finish().expect("shut the target down");
}

/// Prints what each per-namespace target operation costs on this kernel, for
/// one subsystem of 1, 64 and 256 namespaces. It asserts no duration: the
/// numbers size the work a fence and an archive open may do per WAL file.
#[test]
#[cfg(target_os = "linux")]
#[ignore = "needs root and nvmet-tcp"]
fn measure_per_namespace_operation_costs() {
    for namespaces in [1u64, 64, 256] {
        // Direct writes to the stream are not captured by the test harness.
        let report = |operation: &str, started: Instant| {
            let total = started.elapsed().as_secs_f64() * 1_000.0;
            writeln!(
                io::stderr(),
                "COST namespaces={namespaces} operation={operation} total_ms={total:.1} \
                 per_namespace_ms={:.2}",
                total / namespaces as f64,
            )
            .expect("print a measurement");
        };
        let database = [14; 16];
        let started = Instant::now();
        let mut fixture = many_namespace_fixture("cost", database, namespaces, 42, 43);
        report("export_and_connect", started);
        let names: Vec<_> = (0..namespaces)
            .map(|index| wal_export_name(FILES_PER_SUBSYSTEM, database, 0, 1, index))
            .collect();
        let enables: Vec<PathBuf> = names
            .iter()
            .map(|name| {
                PathBuf::from(NVMET)
                    .join("subsystems")
                    .join(&name.nqn)
                    .join(format!("namespaces/{}/enable", name.nsid))
            })
            .collect();
        let toggle = |paths: &[PathBuf]| {
            for enable in paths {
                fs::write(enable, "0").expect("disable a namespace");
                fs::write(enable, "1").expect("enable a namespace");
            }
        };
        let toggle_in_parallel = || {
            std::thread::scope(|scope| {
                for chunk in enables.chunks(enables.len().div_ceil(8)) {
                    scope.spawn(|| toggle(chunk));
                }
            });
        };

        let started = Instant::now();
        for name in &names {
            fixture
                .controller()
                .set_read_only_member(
                    name.nsid,
                    name.uuid,
                    Instant::now() + Duration::from_secs(20),
                )
                .expect("write-protect a namespace");
        }
        report("set_features_protect", started);
        let started = Instant::now();
        toggle(&enables);
        report("disable_enable_host_attached", started);
        let started = Instant::now();
        toggle_in_parallel();
        report("disable_enable_host_attached_8_threads", started);

        let started = Instant::now();
        fixture
            .controller()
            .disconnect(Instant::now() + Duration::from_secs(120))
            .expect("disconnect the controller");
        report("disconnect", started);
        fixture.controller = None;
        let started = Instant::now();
        toggle(&enables);
        report("disable_enable_no_host", started);
        let started = Instant::now();
        toggle_in_parallel();
        report("disable_enable_no_host_8_threads", started);

        // What a commissioning connect costs: connect and wait for the scan.
        let started = Instant::now();
        let controller = fixture
            .connections
            .as_ref()
            .expect("controller registry")
            .connect_controller(
                &fixture.target,
                &fixture.host_nqn,
                rand::random::<[u8; 16]>(),
                None,
                Instant::now() + Duration::from_secs(120),
            )
            .expect("connect again");
        fixture.controller = Some(controller);
        let expected = u32::try_from(namespaces).expect("namespace count fits in u32");
        let deadline = Instant::now() + Duration::from_secs(120);
        while fixture
            .controller()
            .namespace_count_for_test()
            .expect("count controller namespaces")
            != expected
        {
            assert!(Instant::now() < deadline, "the scan did not finish");
            std::thread::sleep(Duration::from_millis(5));
        }
        report("connect_and_scan", started);

        // One sealed marker: a small file and its fsync, on the runner disk.
        let markers = PathBuf::from(format!("/var/tmp/tidehunter-cost-{}", std::process::id()));
        fs::create_dir_all(&markers).expect("create the marker directory");
        let started = Instant::now();
        for index in 0..namespaces {
            let mut marker = File::create(markers.join(index.to_string())).expect("create marker");
            marker.write_all(&[0x5a; 256]).expect("write marker");
            marker.sync_all().expect("sync marker");
        }
        report("marker_write_and_fsync", started);
        fs::remove_dir_all(&markers).expect("remove the marker directory");

        fixture
            .controller()
            .disconnect(Instant::now() + Duration::from_secs(120))
            .expect("disconnect the controller");
        fixture.controller = None;
        let started = Instant::now();
        fixture.finish().expect("shut the target down");
        report("revoke_all", started);
    }
}

/// A controller with 400 exported namespaces must retire through the engine
/// path without a Property Set error or target keep-alive expiry and inside
/// its close deadline. The delete keep-alive is raised before
/// `delete_controller` so nvmet does not expire the controller while the host
/// removes the namespaces.
#[test]
#[cfg(target_os = "linux")]
#[ignore = "needs root and nvmet-tcp"]
fn delete_controller_with_many_namespaces_does_not_time_out() {
    const NAMESPACES: u64 = 400;
    let mut fixture = many_namespace_fixture("many", [12; 16], NAMESPACES, 42, 43);
    fixture.controller().clear_keep_alive_hook_for_test();
    let controller_name = fixture.controller().name_for_test().to_owned();
    let expected_ms =
        delete_keep_alive_tmo(u32::try_from(NAMESPACES).expect("namespace count fits in u32"))
            * 1_000;
    fixture
        .controller()
        .set_after_keep_alive_hook_for_test(Arc::new(move || {
            let actual = get_keep_alive_timer(&controller_name)
                .expect("read back the controller keep-alive timer");
            assert_ne!(
                actual, 5_000,
                "the readback must differ from the connect-time 5 s keep-alive"
            );
            assert_eq!(
                actual, expected_ms,
                "nvmet must accept the raised keep-alive before delete_controller"
            );
        }));
    let marker = format!("delete-many-namespaces-proof-start {}", std::process::id());
    write_kernel_log(&marker).expect("write the kernel log marker");
    let close_deadline = Instant::now() + Duration::from_secs(60);
    let started = Instant::now();
    fixture
        .controller()
        .disconnect(close_deadline)
        .expect("disconnect the controller with many namespaces");
    fixture.controller = None;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(60),
        "controller close took {elapsed:?}, deadline 60 s"
    );
    let log = kernel_log().expect("read the kernel log");
    let Some(start) = log.rfind(&marker) else {
        panic!("the kernel ring dropped the proof marker; the run cannot be checked");
    };
    let failures: Vec<&str> = log[start..]
        .lines()
        .filter(|line| {
            line.contains("Property Set error")
                || (line.contains("keep-alive timer") && line.contains("expired"))
        })
        .collect();
    assert!(
        failures.is_empty(),
        "controller delete logged a Property Set error or keep-alive expiry: {failures:?}"
    );
    fixture.finish().expect("shut the target down");
}

/// Negative control for the proof above: with the engine's keep-alive raise
/// disabled and the target KATO lowered to 1 s, the same 400-namespace delete
/// must log a Property Set error. This proves the dmesg filter is not vacuous.
#[test]
#[cfg(target_os = "linux")]
#[ignore = "needs root and nvmet-tcp"]
fn delete_controller_with_low_keep_alive_reports_property_set_error() {
    const NAMESPACES: u64 = 400;
    let mut fixture = many_namespace_fixture("low-kato", [13; 16], NAMESPACES, 44, 45);
    let controller_name = fixture.controller().name_for_test().to_owned();
    // Keep the test no-op keep-alive hook so the engine does not raise KATO.
    let deadline = Instant::now() + Duration::from_secs(30);
    set_keep_alive_timer_for_test(&controller_name, 1, deadline)
        .expect("lower the target keep-alive to 1 s");
    assert_eq!(
        get_keep_alive_timer(&controller_name).expect("read back the lowered keep-alive"),
        1_000,
        "nvmet must accept the 1 s keep-alive before the negative-control delete"
    );
    let marker = format!("delete-low-keep-alive-proof-start {}", std::process::id());
    write_kernel_log(&marker).expect("write the kernel log marker");
    let close_deadline = Instant::now() + Duration::from_secs(60);
    let _ = fixture.controller().disconnect(close_deadline);
    fixture.controller = None;
    let log = kernel_log().expect("read the kernel log");
    let Some(start) = log.rfind(&marker) else {
        panic!("the kernel ring dropped the negative-control marker; the run cannot be checked");
    };
    let errors: Vec<&str> = log[start..]
        .lines()
        .filter(|line| line.contains("Property Set error"))
        .collect();
    assert!(
        !errors.is_empty(),
        "the negative control must observe a Property Set error; log after marker: {:?}",
        &log[start..]
    );
    let _ = fixture.finish();
}
