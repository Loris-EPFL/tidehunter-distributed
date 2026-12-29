use super::*;

impl LiveController {
    /// Write-protect another namespace of the same subsystem. The namespace is
    /// identified through this controller's admin queue, never through the
    /// namespace block device: the kernel may group several host controllers
    /// under one subsystem, which is exactly the case write protection fences.
    pub(in crate::distributed::nvmeof) fn set_read_only_member(
        &mut self,
        nsid: u32,
        uuid: [u8; 16],
        deadline: Instant,
    ) -> io::Result<()> {
        if nsid == 0 || uuid == [0; 16] {
            return Err(invalid("invalid namespace identity"));
        }
        self.set_read_only_admin(nsid, uuid, deadline)
    }

    /// Runs the write-protection sequence on the owned controller's admin
    /// queue: the namespace identity proof, Set Features (FID 0x84), and the
    /// identify read-back. The UUID descriptor proves the nsid belongs to the
    /// expected namespace of this subsystem, and the identify write-protect
    /// bit proves the policy is applied.
    pub(super) fn set_read_only_admin(
        &mut self,
        nsid: u32,
        uuid: [u8; 16],
        deadline: Instant,
    ) -> io::Result<()> {
        let (file, controller_path) = self.open_admin_device(deadline)?;
        write_protect_namespace(
            &mut KernelWriteProtectAdmin {
                file: &file,
                controller_path: &controller_path,
            },
            nsid,
            uuid,
            deadline,
        )?;
        self.verify()
    }

    /// Opens the controller's admin character device without waiting for a
    /// device node. A controller delete must not block on a missing node; a
    /// failed open is logged and the delete proceeds.
    pub(super) fn open_admin_device_now(&self) -> io::Result<(File, PathBuf)> {
        let controller_path = Path::new("/dev").join(&self.resolver.name);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&controller_path)
            .map_err(|error| {
                with_context("open controller admin device", &controller_path, error)
            })?;
        let metadata = file.metadata()?;
        let device = sys::device_number(metadata.rdev());
        if !metadata.file_type().is_char_device() || device != attr(&self.pinned().join("dev"))? {
            return Err(invalid("controller device number mismatch"));
        }
        self.verify()?;
        Ok((file, controller_path))
    }

    /// Opens the controller's admin character device and verifies that it is
    /// still the pinned controller of this connection.
    pub(super) fn open_admin_device(&self, deadline: Instant) -> io::Result<(File, PathBuf)> {
        let controller_path = Path::new("/dev").join(&self.resolver.name);
        let _ = wait_for_device(
            "open controller admin device",
            &controller_path,
            &self.resolver.name,
            DeviceNode::Controller,
            deadline,
            || self.verify(),
            || {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&controller_path)
            },
        )?;
        self.open_admin_device_now()
    }
}

/// NVMe admin passthrough ioctl request number (`NVME_IOCTL_ADMIN_CMD`).
pub(super) const NVME_IOCTL_ADMIN_CMD: libc::c_ulong = 0xc048_4e41;

/// NVMe admin Set Features opcode.
pub(super) const NVME_ADMIN_SET_FEATURES: u8 = 0x09;

/// NVMe Keep Alive Timer feature identifier.
pub(super) const NVME_FEAT_KEEP_ALIVE_TIMER: u32 = 0x0f;

/// Set the controller's Keep Alive Timer feature (FID 0x0F) to
/// `keep_alive_secs` seconds. nvmet restarts its traffic keep-alive timer with
/// the new value, so a controller delete can outlast namespace removal.
pub(super) fn set_keep_alive_timer(
    file: &File,
    controller_path: &Path,
    keep_alive_secs: u32,
    deadline: Instant,
) -> io::Result<()> {
    let ms = remaining(deadline)?
        .min(Duration::from_secs(5))
        .as_millis()
        .clamp(1, u32::MAX as u128) as u32;
    let mut cmd = NvmeAdminCommand {
        opcode: NVME_ADMIN_SET_FEATURES,
        nsid: 0,
        cdw10: NVME_FEAT_KEEP_ALIVE_TIMER,
        cdw11: keep_alive_secs.saturating_mul(1_000),
        timeout_ms: ms,
        ..Default::default()
    };
    // SAFETY: `cmd` is a `#[repr(C)]` `nvme_passthru_cmd` with the exact
    // layout the kernel expects; `file` is the open controller admin char
    // device; the ioctl is synchronous and reads/writes only `cmd`.
    let status = unsafe { libc::ioctl(file.as_raw_fd(), NVME_IOCTL_ADMIN_CMD, &mut cmd) };
    if status < 0 {
        return Err(with_context(
            "controller keep-alive Set Features admin command",
            controller_path,
            io::Error::last_os_error(),
        ));
    }
    if status != 0 {
        return Err(invalid("controller keep-alive Set Features failed"));
    }
    Ok(())
}

/// Identify Namespace (`cns` 0) or its Identification Descriptor List (`cns`
/// 0x03) on a controller's admin queue. The nsid is scoped to the subsystem
/// the verified controller is attached to, so no block device or subsystem
/// controller count is involved.
pub(super) fn identify_namespace(
    file: &File,
    controller_path: &Path,
    nsid: u32,
    cns: u32,
    deadline: Instant,
) -> io::Result<[u8; 4096]> {
    let mut identify = [0u8; 4096];
    let ms = remaining(deadline)?.as_millis().clamp(1, u32::MAX as u128) as u32;
    let mut cmd = NvmeAdminCommand {
        opcode: 0x06,
        nsid,
        addr: identify.as_mut_ptr() as u64,
        data_len: 4096,
        cdw10: cns,
        timeout_ms: ms,
        ..Default::default()
    };
    // SAFETY: the command matches nvme_passthru_cmd, its data_len matches the
    // live 4096-byte identify buffer, and the ioctl is synchronous.
    let status = unsafe { libc::ioctl(file.as_raw_fd(), NVME_IOCTL_ADMIN_CMD, &mut cmd) };
    if status < 0 {
        return Err(with_context(
            "namespace identify admin command",
            controller_path,
            io::Error::last_os_error(),
        ));
    }
    if status != 0 {
        return Err(invalid("namespace identify failed"));
    }
    Ok(identify)
}

/// The admin queue commands namespace write protection issues. A test double
/// implements it, so the sequence below runs without a kernel controller.
pub(in crate::distributed::nvmeof) trait WriteProtectAdmin {
    /// Identify Namespace Identification Descriptor List (`cns` 0x03) or
    /// Identify Namespace (`cns` 0).
    fn identify(&mut self, nsid: u32, cns: u32, deadline: Instant) -> io::Result<[u8; 4096]>;
    /// Set Features for the namespace: `fid` in CDW10, `value` in CDW11.
    fn set_features(
        &mut self,
        nsid: u32,
        fid: u32,
        value: u32,
        deadline: Instant,
    ) -> io::Result<()>;
}

/// Prove the namespace identity, apply write protection, then prove the device
/// applied it (identify byte 99 bit 0). One body serves the kernel admin queue
/// and its test double, so a wrong order or a missing read-back fails both.
pub(in crate::distributed::nvmeof) fn write_protect_namespace(
    admin: &mut impl WriteProtectAdmin,
    nsid: u32,
    uuid: [u8; 16],
    deadline: Instant,
) -> io::Result<()> {
    let descriptors = admin.identify(nsid, 0x03, deadline)?;
    if namespace_uuid(&descriptors) != Some(uuid) {
        return Err(invalid("namespace identify UUID mismatch"));
    }
    admin.set_features(nsid, 0x84, 1, deadline)?;
    let after = admin.identify(nsid, 0, deadline)?;
    if after[99] & 1 == 0 {
        return Err(invalid("namespace write protection not applied"));
    }
    Ok(())
}

/// The kernel admin queue of one owned controller.
pub(super) struct KernelWriteProtectAdmin<'a> {
    file: &'a File,
    controller_path: &'a Path,
}

impl WriteProtectAdmin for KernelWriteProtectAdmin<'_> {
    fn identify(&mut self, nsid: u32, cns: u32, deadline: Instant) -> io::Result<[u8; 4096]> {
        identify_namespace(self.file, self.controller_path, nsid, cns, deadline)
    }

    fn set_features(
        &mut self,
        nsid: u32,
        fid: u32,
        value: u32,
        deadline: Instant,
    ) -> io::Result<()> {
        let ms = remaining(deadline)?.as_millis().clamp(1, u32::MAX as u128) as u32;
        let mut cmd = NvmeAdminCommand {
            opcode: 0x09,
            nsid,
            cdw10: fid,
            cdw11: value,
            timeout_ms: ms,
            ..Default::default()
        };
        // SAFETY: the command matches nvme_passthru_cmd and remains valid for the synchronous ioctl.
        let status = unsafe { libc::ioctl(self.file.as_raw_fd(), NVME_IOCTL_ADMIN_CMD, &mut cmd) };
        if status < 0 {
            return Err(with_context(
                "namespace write-protection admin command",
                self.controller_path,
                io::Error::last_os_error(),
            ));
        }
        if status != 0 {
            return Err(invalid("namespace write protection failed"));
        }
        Ok(())
    }
}

/// The namespace UUID from an Identify Namespace Identification Descriptor
/// List (`cns` 0x03). Linux nvmet reports the configfs `device_uuid` as a
/// 16-byte UUID descriptor; Identify Namespace itself starts with the size and
/// capacity, so it cannot prove the namespace identity.
pub(super) fn namespace_uuid(descriptors: &[u8]) -> Option<[u8; 16]> {
    let mut rest = descriptors;
    while rest.len() >= 4 {
        let kind = rest[0];
        let len = usize::from(rest[1]);
        if len == 0 || rest.len() < 4 + len {
            return None;
        }
        if kind == 0x03 && len == 16 {
            let mut uuid = [0u8; 16];
            uuid.copy_from_slice(&rest[4..20]);
            return Some(uuid);
        }
        rest = &rest[4 + len..];
    }
    None
}
