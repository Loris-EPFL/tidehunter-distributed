use super::*;

/// A loopback nvmet export with one 128 MiB file namespace, owned by this
/// test. Global configfs and port 1001 are unique to one root test at a time;
/// the test refuses a host that already exports anything.
#[cfg(target_os = "linux")]
struct LoopbackTarget {
    configfs: PathBuf,
    subsystem: String,
    host_nqn: String,
    image: PathBuf,
    registry: PathBuf,
}

#[cfg(target_os = "linux")]
impl LoopbackTarget {
    fn create() -> Self {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt};
        let configfs = PathBuf::from("/sys/kernel/config/nvmet");
        assert!(
            std::fs::metadata("/").unwrap().uid() == 0,
            "this proof test requires root"
        );
        for name in ["ports", "subsystems"] {
            assert!(
                std::fs::read_dir(configfs.join(name))
                    .unwrap()
                    .next()
                    .is_none(),
                "the nvmet {name} directory must be empty"
            );
        }
        let suffix = std::process::id();
        let subsystem = format!("nqn.2026-12.test:commission-race-{suffix}");
        let host_nqn = format!("nqn.2026-12.test:commission-race-{suffix}-host");
        let image = PathBuf::from(format!("/tmp/commission-race-{suffix}.img"));
        let registry = PathBuf::from(format!("/tmp/commission-race-registry-{suffix}"));
        let _ = std::fs::remove_dir_all(&registry);
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&registry)
            .unwrap();
        let file = File::create(&image).unwrap();
        file.set_len(128 << 20).unwrap();
        std::fs::create_dir_all(configfs.join("hosts").join(&host_nqn)).unwrap();
        std::fs::create_dir_all(configfs.join("ports/1001")).unwrap();
        let sub = configfs.join("subsystems").join(&subsystem);
        std::fs::create_dir_all(sub.join("namespaces/1")).unwrap();
        for (attribute, value) in [
            ("addr_trtype", "tcp"),
            ("addr_adrfam", "ipv4"),
            ("addr_traddr", "127.0.0.1"),
            ("addr_trsvcid", "4421"),
        ] {
            std::fs::write(configfs.join("ports/1001").join(attribute), value).unwrap();
        }
        std::fs::write(
            sub.join("namespaces/1/device_path"),
            image.to_str().unwrap(),
        )
        .unwrap();
        std::fs::write(
            sub.join("namespaces/1/device_uuid"),
            "11111111-1111-1111-1111-111111111111",
        )
        .unwrap();
        std::fs::write(sub.join("namespaces/1/enable"), "1").unwrap();
        std::os::unix::fs::symlink(
            &sub,
            configfs.join("ports/1001/subsystems").join(&subsystem),
        )
        .unwrap();
        std::os::unix::fs::symlink(
            configfs.join("hosts").join(&host_nqn),
            sub.join("allowed_hosts").join(&host_nqn),
        )
        .unwrap();
        Self {
            configfs,
            subsystem,
            host_nqn,
            image,
            registry,
        }
    }

    fn teardown(&self) {
        let sub = self.configfs.join("subsystems").join(&self.subsystem);
        let _ = std::fs::remove_file(
            self.configfs
                .join("ports/1001/subsystems")
                .join(&self.subsystem),
        );
        let _ = std::fs::remove_file(sub.join("allowed_hosts").join(&self.host_nqn));
        let _ = std::fs::write(sub.join("namespaces/1/enable"), "0");
        let _ = std::fs::remove_dir(sub.join("namespaces/1"));
        let _ = std::fs::remove_dir(sub.join("namespaces"));
        let _ = std::fs::remove_dir(&sub);
        let _ = std::fs::remove_dir(self.configfs.join("ports/1001"));
        let _ = std::fs::remove_dir(self.configfs.join("hosts").join(&self.host_nqn));
        // A failed iteration must not leave its controller attached.
        for entry in std::fs::read_dir("/sys/class/nvme")
            .into_iter()
            .flatten()
            .flatten()
        {
            let path = entry.path();
            let host = std::fs::read_to_string(path.join("hostnqn")).unwrap_or_default();
            let transport = std::fs::read_to_string(path.join("transport")).unwrap_or_default();
            if host.trim() == self.host_nqn && transport.trim() == "tcp" {
                let _ = std::fs::write(path.join("delete_controller"), "1");
            }
        }
        let _ = std::fs::remove_dir_all(&self.registry);
        let _ = std::fs::remove_file(&self.image);
    }
}

#[cfg(target_os = "linux")]
impl Drop for LoopbackTarget {
    fn drop(&mut self) {
        self.teardown();
    }
}

/// Text of the kernel ring buffer, oldest message first.
#[cfg(target_os = "linux")]
pub(in crate::distributed::nvmeof) fn kernel_log() -> io::Result<String> {
    // SYSLOG_ACTION_SIZE_BUFFER and SYSLOG_ACTION_READ_ALL from
    // include/uapi/linux/syslog.h; libc does not export the action names.
    const SIZE_BUFFER: libc::c_int = 10;
    const READ_ALL: libc::c_int = 3;
    // SAFETY: SIZE_BUFFER reads no memory and accepts a null buffer.
    let size = unsafe { libc::klogctl(SIZE_BUFFER, std::ptr::null_mut(), 0) };
    if size < 0 {
        return Err(io::Error::last_os_error());
    }
    // The buffer holds the whole ring, so READ_ALL can return every message
    // the ring kept; a message written after SIZE_BUFFER is truncated only
    // when the ring wrapped in between, which `rfind` below detects.
    let mut buffer = vec![0_u8; size as usize];
    // SAFETY: the pointer and length describe the live allocation above.
    let read = unsafe {
        libc::klogctl(
            READ_ALL,
            buffer.as_mut_ptr().cast(),
            buffer.len() as libc::c_int,
        )
    };
    if read < 0 {
        return Err(io::Error::last_os_error());
    }
    buffer.truncate(read as usize);
    Ok(String::from_utf8_lossy(&buffer).into_owned())
}

/// Writes one line to the kernel log, so the proof can ignore earlier lines.
#[cfg(target_os = "linux")]
pub(in crate::distributed::nvmeof) fn write_kernel_log(line: &str) -> io::Result<()> {
    let mut message = String::with_capacity(line.len() + 1);
    message.push_str(line);
    message.push('\n');
    OpenOptions::new()
        .write(true)
        .open("/dev/kmsg")?
        .write_all(message.as_bytes())
}

/// Fails unless the kernel log after `marker` has no failed namespace I/O.
/// A marker that the ring dropped makes the proof unavailable, not passed.
#[cfg(target_os = "linux")]
fn assert_no_failed_namespace_io(marker: &str) {
    let log = kernel_log().expect("read the kernel log");
    let Some(start) = log.rfind(marker) else {
        panic!("the kernel ring dropped the proof marker; the run cannot be checked");
    };
    let failed: Vec<&str> = log[start..]
        .lines()
        .filter(|line| line.contains("no available path") || line.contains("Buffer I/O error"))
        .collect();
    assert!(
        failed.is_empty(),
        "failed namespace I/O during the proof run: {failed:?}"
    );
}

/// Root-only proof of the fleet failure: connect the commissioning controller,
/// write-protect through its admin queue, and remove it in one cycle, 200
/// times. The kernel log after the start marker must show no
/// `no available path` or `Buffer I/O error` line. Run with
/// `cargo test ... real_commissioning -- --ignored --test-threads=1`.
#[test]
#[cfg(target_os = "linux")]
#[ignore = "root only: creates the nvmet loopback export on 127.0.0.1:4421"]
fn real_commissioning_disconnect_repeats_without_failed_block_io() {
    let target = LoopbackTarget::create();
    let registry = LiveConnectionRegistry::open(&target.registry, RegistryMode::Retire).unwrap();
    let nqn = target.subsystem.clone();
    let connect = LiveConnectTarget {
        nqn: nqn.clone(),
        uuid: [0x11; 16],
        nsid: 1,
        bytes: 128 << 20,
        block_size: 512,
        address: "127.0.0.1".into(),
        service: 4421,
        transport: NvmeofTransport::Tcp,
        geometry: LiveQueueGeometry::default(),
    };
    let host_id = [0x22; 16];
    let marker = format!("commission-race-proof-start {}", std::process::id());
    write_kernel_log(&marker).expect("write the kernel log marker");
    for iteration in 0..200 {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut controller = registry
            .connect_controller(&connect, &target.host_nqn, host_id, None, deadline)
            .unwrap_or_else(|error| panic!("iteration {iteration} connect: {error}"));
        controller
            .set_read_only_member(1, [0x11; 16], deadline)
            .unwrap_or_else(|error| panic!("iteration {iteration} write protect: {error}"));
        controller
            .settle_namespace(deadline)
            .unwrap_or_else(|error| panic!("iteration {iteration} settle: {error}"));
        if iteration == 0 {
            // The teardown must drain the visible multipath head, whose
            // `device` link names the subsystem rather than the controller.
            // This export has one path, so removing the controller leaves the
            // head pathless and its deferred scan must run before the delete.
            let mut seen = false;
            for entry in std::fs::read_dir("/sys/class/nvme").unwrap() {
                let path = entry.unwrap().path();
                let host = std::fs::read_to_string(path.join("hostnqn")).unwrap_or_default();
                if host.trim() != target.host_nqn {
                    continue;
                }
                let name = path.file_name().unwrap().to_str().unwrap();
                let ctrl = std::fs::canonicalize(&path).unwrap();
                let disks =
                    owned_visible_disks(Path::new("/sys/class/block"), &ctrl, name, |_| true)
                        .unwrap();
                if !disks.iter().any(|disk| disk.head && disk.pathless) {
                    panic!(
                        "teardown must exercise a pathless multipath head for {name}, saw {:?}",
                        disks
                            .iter()
                            .map(|disk| (&disk.name, disk.head, disk.pathless))
                            .collect::<Vec<_>>()
                    );
                }
                seen = true;
            }
            assert!(seen, "connected controller not found in sysfs");
        }
        controller
            .disconnect(deadline)
            .unwrap_or_else(|error| panic!("iteration {iteration} disconnect: {error}"));
    }
    assert_no_failed_namespace_io(&marker);
}
