use super::*;

/// The resolver's own identity check reports a vanished or replaced controller
/// as the typed lost cause, so a reconnect classifies it like an EIO.
#[test]
fn resolver_verify_types_a_vanished_or_replaced_controller_as_lost() {
    let temp = tempdir::TempDir::new("resolver-verify-lost").unwrap();
    let controllers = temp.path().join("controllers");
    let controller = controllers.join("nvme7");
    std::fs::create_dir_all(&controller).unwrap();
    let target = LiveConnectTarget {
        nqn: "nqn.2026-01.test:sub".into(),
        uuid: [1; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: Default::default(),
    };
    let host_nqn = "nqn.2026-01.test:host";
    let host_id = [2; 16];
    let directory = File::open(&controller).unwrap();
    let metadata = directory.metadata().unwrap();
    let write = |hostnqn: &str| {
        std::fs::write(controller.join("subsysnqn"), "nqn.2026-01.test:sub\n").unwrap();
        std::fs::write(controller.join("transport"), "tcp\n").unwrap();
        std::fs::write(controller.join("hostnqn"), format!("{hostnqn}\n")).unwrap();
        std::fs::write(
            controller.join("hostid"),
            "02020202-0202-0202-0202-020202020202\n",
        )
        .unwrap();
        std::fs::write(
            controller.join("address"),
            "traddr=127.0.0.1,trsvcid=4420\n",
        )
        .unwrap();
    };
    write(host_nqn);
    let resolver = LiveNamespaceResolver {
        target: target.clone(),
        host_nqn: host_nqn.into(),
        host_id,
        name: "nvme7".into(),
        directory,
        inode: metadata.ino(),
        device: metadata.dev(),
        queue: OnceLock::new(),
        controller_root: controllers.clone(),
        block_root: PathBuf::from("/sys/class/block"),
        udev_queue: temp.path().join("no-udev-queue"),
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
        disks: Mutex::default(),
        inline: Default::default(),
        hooks: Default::default(),
    };
    resolver.verify().expect("the matching controller verifies");
    // A live controller with another host identity is a real mismatch.
    write("nqn.2026-01.test:other");
    let error = resolver
        .verify()
        .expect_err("another host identity is fatal");
    assert!(!crate::distributed::nvmeof::live_namespace::controller_lost(&error));
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    // The same name resolving to a replacement object is the lost cause.
    std::fs::remove_dir_all(&controller).unwrap();
    std::fs::create_dir_all(&controller).unwrap();
    let error = resolver
        .verify()
        .expect_err("a replacement object cannot be the pinned controller");
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "a replaced controller is lost: {error}"
    );
    // A vanished name is lost as well.
    std::fs::remove_dir_all(&controller).unwrap();
    let error = resolver
        .verify()
        .expect_err("a vanished controller is lost");
    assert!(crate::distributed::nvmeof::live_namespace::controller_lost(
        &error
    ));
}

/// A controller the kernel still connects is not ready: the resolver waits
/// within its deadline instead of binding the disk or failing it as lost. An
/// identity mismatch stays fatal.
#[test]
fn resolver_waits_for_a_connecting_controller_and_keeps_identity_fatal() {
    let temp = tempdir::TempDir::new("resolver-wait-live").unwrap();
    let controllers = temp.path().join("controllers");
    let controller = controllers.join("nvme7");
    std::fs::create_dir_all(&controller).unwrap();
    let target = LiveConnectTarget {
        nqn: "nqn.2026-01.test:sub".into(),
        uuid: [1; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: Default::default(),
    };
    let host_nqn = "nqn.2026-01.test:host";
    let host_id = [2; 16];
    let write = |state: &str| {
        std::fs::write(controller.join("subsysnqn"), "nqn.2026-01.test:sub\n").unwrap();
        std::fs::write(controller.join("transport"), "tcp\n").unwrap();
        std::fs::write(controller.join("hostnqn"), format!("{host_nqn}\n")).unwrap();
        std::fs::write(
            controller.join("hostid"),
            "02020202-0202-0202-0202-020202020202\n",
        )
        .unwrap();
        std::fs::write(
            controller.join("address"),
            "traddr=127.0.0.1,trsvcid=4420\n",
        )
        .unwrap();
        std::fs::write(controller.join("state"), format!("{state}\n")).unwrap();
    };
    write("connecting");
    let directory = File::open(&controller).unwrap();
    let metadata = directory.metadata().unwrap();
    let resolver = LiveNamespaceResolver {
        target: target.clone(),
        host_nqn: host_nqn.into(),
        host_id,
        name: "nvme7".into(),
        directory,
        inode: metadata.ino(),
        device: metadata.dev(),
        queue: OnceLock::new(),
        controller_root: controllers.clone(),
        block_root: PathBuf::from("/sys/class/block"),
        udev_queue: temp.path().join("no-udev-queue"),
        keep_alive_tmo: KEEP_ALIVE_TMO_SECS,
        disks: Mutex::default(),
        inline: Default::default(),
        hooks: Default::default(),
    };
    // The bounded wait ends at its own deadline and never reports a loss.
    let error = resolver
        .wait_live(Instant::now() + EXPECTED_TIMEOUT)
        .expect_err("a controller the kernel still connects is not ready");
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "readiness waits out the deadline; it does not fail as lost: {error}"
    );
    // The same controller becomes ready when the kernel turns it live.
    write("live");
    resolver
        .wait_live(Instant::now() + PROGRESS_CAP)
        .expect("a live controller is ready");
    // A different subsystem identity is a real mismatch, even when live.
    std::fs::write(controller.join("subsysnqn"), "nqn.2026-01.test:other\n").unwrap();
    let error = resolver
        .wait_live(Instant::now() + PROGRESS_CAP)
        .expect_err("a changed subsystem identity is fatal");
    assert_eq!(
        error.kind(),
        io::ErrorKind::InvalidData,
        "the mismatch keeps its fatal class: {error}"
    );
    assert!(
        !crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "a live controller with another subsystem is not a lost controller: {error}"
    );
}

/// Root only, on a real RDMA card. `TH_INLINE_TARGET` names a file namespace
/// that a script exported: `nqn uuid-hex address service bytes`. Connects as a
/// writer (and so runs the in-capsule proof), prints `PROVED`, waits for a line
/// on stdin, then writes and reads back 4, 8, 16 and 32 KiB.
#[test]
#[cfg(target_os = "linux")]
#[ignore = "root only: needs an exported RDMA namespace in TH_INLINE_TARGET"]
fn kernel_in_capsule_proof() {
    use std::os::unix::fs::FileExt;
    #[repr(C, align(4096))]
    struct Page([u8; 32 << 10]);

    let spec = std::env::var("TH_INLINE_TARGET").expect("TH_INLINE_TARGET");
    let fields: Vec<_> = spec.split_whitespace().collect();
    let [nqn, uuid, address, service, bytes] = fields[..] else {
        panic!("TH_INLINE_TARGET needs five fields");
    };
    let target = LiveConnectTarget {
        nqn: nqn.to_owned(),
        uuid: u128::from_str_radix(uuid, 16).unwrap().to_be_bytes(),
        nsid: 1,
        bytes: bytes.parse().unwrap(),
        block_size: 4096,
        address: address.to_owned(),
        service: service.parse().unwrap(),
        transport: NvmeofTransport::Rdma,
        geometry: LiveQueueGeometry::default(),
    };
    let temp = tempdir::TempDir::new("inline-proof").unwrap();
    let registry =
        LiveConnectionRegistry::open(&temp.path().join("registry"), RegistryMode::Retire).unwrap();
    let connected = registry.connect(
        &target,
        "nqn.2026-12.local.inline-data:engine",
        [0x33; 16],
        LiveNamespaceAccess::ReadWrite,
        None,
        Instant::now() + Duration::from_secs(30),
    );
    let (mut controller, binding) = match connected {
        Ok(connected) => connected,
        Err(error) => panic!("REFUSED: {error}"),
    };
    println!("PROVED {}", binding.namespace_path.display());
    std::io::stdin().read_line(&mut String::new()).unwrap();
    // Verifies the descriptor's identity: a device name that was reused while
    // this test waited is refused, never written.
    let namespace = LiveNamespace::open(&binding).unwrap();
    let file = &namespace.file;
    for (index, kib) in [4_usize, 8, 16, 32].into_iter().enumerate() {
        let mut data = Box::new(Page([index as u8 + 1; 32 << 10]));
        let offset = (index as u64) << 15;
        file.write_all_at(&data.0[..kib << 10], offset).unwrap();
        data.0.fill(0);
        file.read_exact_at(&mut data.0[..kib << 10], offset)
            .unwrap();
        assert!(data.0[..kib << 10].iter().all(|b| *b == index as u8 + 1));
        println!("WROTE {kib} KiB");
    }
    // Adjacent writes submitted in one call: the block layer plugs them and may
    // merge them into one command on the path disk. Single blocks, packed
    // neighbours of two blocks, and each batch sent again as a page retry.
    const BLOCKS: [usize; 6] = [1, 1, 1, 2, 2, 1];
    let mut ring = io_uring::IoUring::new(8).unwrap();
    for round in 0..64_usize {
        let mut data = Box::new(Page([0; 32 << 10]));
        for (block, bytes) in data.0.chunks_mut(4096).enumerate() {
            bytes.fill((round * 8 + block) as u8);
        }
        let start = (1 << 20) + (round as u64) * (32 << 10);
        for attempt in 0..2 {
            let mut at = 0;
            for blocks in BLOCKS {
                let write = io_uring::opcode::Write::new(
                    io_uring::types::Fd(file.as_raw_fd()),
                    data.0[at..].as_ptr(),
                    (blocks * 4096) as u32,
                )
                .offset(start + at as u64)
                .build()
                .user_data((blocks * 4096) as u64);
                // SAFETY: `data` and `file` live until the completions, which
                // are all waited for below before either is dropped.
                unsafe { ring.submission().push(&write) }.unwrap();
                at += blocks * 4096;
            }
            ring.submit_and_wait(BLOCKS.len()).unwrap();
            for done in ring.completion() {
                assert_eq!(
                    done.result() as u64,
                    done.user_data(),
                    "batched write, round {round} attempt {attempt}"
                );
            }
        }
        let mut read = Box::new(Page([0; 32 << 10]));
        file.read_exact_at(&mut read.0, start).unwrap();
        assert!(read.0 == data.0, "read back of round {round}");
    }
    println!("WROTE batched");
    drop(namespace);
    controller
        .disconnect(Instant::now() + Duration::from_secs(30))
        .unwrap();
}

/// Accepts the probe, as no healthy target does.
struct AcceptingProbe(Arc<AtomicUsize>);

impl super::inline::ProbeTarget for AcceptingProbe {
    fn advertised_bytes(&mut self) -> io::Result<u32> {
        Ok(16 << 10)
    }

    fn blocks(&mut self) -> io::Result<(u64, u32)> {
        Ok((1, 4096))
    }

    fn write(&mut self, _start: u64, _blocks: u32, _bytes: u32) -> io::Result<u32> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(0)
    }

    fn lost(&self) -> bool {
        false
    }

    fn limit_request(&mut self, _kib: u32) -> io::Result<()> {
        Ok(())
    }
}

/// The resolve path reaches the gate: a writable RDMA namespace is not handed
/// out without the proof, a shared reader and TCP need none.
#[test]
fn only_a_writable_rdma_namespace_waits_for_the_proof() {
    use LiveNamespaceAccess::{ReadShared, ReadWrite};
    for (transport, name, access, probes) in [
        (NvmeofTransport::Rdma, "rdma", ReadWrite, 1),
        (NvmeofTransport::Rdma, "rdma", ReadShared, 0),
        (NvmeofTransport::Tcp, "tcp", ReadWrite, 0),
    ] {
        let temp = tempdir::TempDir::new("namespace-proof").unwrap();
        let (mut resolver, controllers, block_root) =
            namespace_resolver_fixture(&temp, "nvme7", None);
        resolver.target.transport = transport;
        std::fs::write(controllers.join("nvme7/transport"), format!("{name}\n")).unwrap();
        let disk = block_root.join("nvme7n1");
        std::fs::create_dir_all(&disk).unwrap();
        std::os::unix::fs::symlink(controllers.join("nvme7"), disk.join("device")).unwrap();
        let uuid = "01010101-0101-0101-0101-010101010101";
        for (attribute, value) in [
            ("hidden", "0\n".to_owned()),
            ("nsid", "1\n".to_owned()),
            ("uuid", format!("{uuid}\n")),
            ("wwid", format!("uuid.{uuid}\n")),
            ("dev", "259:7\n".to_owned()),
        ] {
            std::fs::write(disk.join(attribute), value).unwrap();
        }
        resolver.hooks.binding_file = Some(temp.path().join("namespace"));
        let writes = Arc::new(AtomicUsize::new(0));
        *resolver.inline.double.lock().unwrap() = Some(Box::new(AcceptingProbe(writes.clone())));
        let binding = resolver.resolve_namespace(1, [1; 16], access, Instant::now() + PROGRESS_CAP);
        assert_eq!(binding.is_ok(), probes == 0, "{name} {access:?}");
        assert_eq!(writes.load(Ordering::Relaxed), probes);
    }
}

#[test]
fn a_known_namespace_resolves_without_a_scan_until_its_disk_changes() {
    let temp = tempdir::TempDir::new("namespace-index").unwrap();
    let (resolver, controllers, block_root) = namespace_resolver_fixture(&temp, "nvme7", None);
    let disk = block_root.join("nvme7n1");
    std::fs::create_dir_all(&disk).unwrap();
    let link = disk.join("device");
    std::os::unix::fs::symlink(controllers.join("nvme7"), &link).unwrap();
    let uuid = "01010101-0101-0101-0101-010101010101";
    for (attribute, value) in [
        ("hidden", "0\n".to_owned()),
        ("nsid", "1\n".to_owned()),
        ("uuid", format!("{uuid}\n")),
        ("wwid", format!("uuid.{uuid}\n")),
        ("dev", "259:7\n".to_owned()),
    ] {
        std::fs::write(disk.join(attribute), value).unwrap();
    }
    let resolve =
        || resolver.wait_for_namespace_disk(1, [1; 16], Instant::now() + PROGRESS_CAP, None);
    let found = (PathBuf::from("/dev/nvme7n1"), "259:7".to_owned());
    assert_eq!(resolve().unwrap(), found);

    // A scan skips a disk without its parent link, so this is an indexed hit.
    std::fs::remove_file(&link).unwrap();
    assert_eq!(resolve().unwrap(), found);

    // The disk now names another namespace: the entry is dropped, and the
    // scan reports the mismatch.
    std::os::unix::fs::symlink(controllers.join("nvme7"), &link).unwrap();
    let other = "02020202-0202-0202-0202-020202020202";
    std::fs::write(disk.join("uuid"), format!("{other}\n")).unwrap();
    let error = resolve().unwrap_err();
    assert!(error.to_string().contains("UUID mismatch"), "{error}");
}
