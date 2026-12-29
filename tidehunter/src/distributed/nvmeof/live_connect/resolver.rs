use super::*;

impl LiveNamespaceResolver {
    /// What the connect-time geometry check observed on this controller. `None`
    /// before that check, so a fixture controller never reports a geometry.
    pub(crate) fn evidence(&self) -> Option<LiveControllerEvidence> {
        let (queue_count, sqsize) = *self.queue.get()?;
        Some(LiveControllerEvidence {
            queue_count,
            sqsize,
            keep_alive_tmo: self.keep_alive_tmo,
            sysfs_device: self.device,
            sysfs_inode: self.inode,
        })
    }

    /// Whether the pinned controller is verifiably not live: its state file is
    /// not `live`, its sysfs entry vanished or was reused, or its pinned
    /// directory is gone. A controller the kernel is still deleting counts as
    /// lost, because no new I/O can succeed on it.
    ///
    /// This reads sysfs, so callers run it only on an error path, after an
    /// ambiguous errno. An unreadable state is not proof of loss: it keeps the
    /// fatal verdict.
    pub(crate) fn lost(&self) -> bool {
        let pinned = self.pinned();
        if std::fs::metadata(&pinned).is_err() {
            return true;
        }
        match std::fs::metadata(self.controller_root.join(&self.name)) {
            Ok(meta) if meta.ino() == self.inode && meta.dev() == self.device => {}
            // A vanished or renumbered sysfs entry cannot be this controller.
            Ok(_) => return true,
            Err(error) if vanished(&error) => return true,
            Err(_) => return false,
        }
        match attr(&pinned.join("state")) {
            Ok(state) => state != "live",
            Err(error) => vanished(&error),
        }
    }

    pub(super) fn pinned(&self) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", self.directory.as_raw_fd()))
    }

    pub(super) fn verify(&self) -> io::Result<()> {
        // Every failure is typed: a vanished or replaced controller is the
        // resumable lost cause, a live object with other identity facts is a
        // real mismatch. The write and read open paths classify by that cause.
        let read = |path: &Path| attr(path).map_err(lost_if_vanished);
        let p = self.pinned();
        let meta = self.directory.metadata()?;
        if meta.ino() != self.inode || meta.dev() != self.device {
            return Err(controller_lost_error());
        }
        let current = match std::fs::metadata(self.controller_root.join(&self.name)) {
            Ok(current) => current,
            // The name no longer resolves: the pinned controller is gone.
            Err(error) if vanished(&error) => return Err(controller_lost_error()),
            Err(error) => return Err(error),
        };
        if current.ino() != self.inode || current.dev() != self.device {
            // The name now resolves to a replacement, so the pinned object is
            // gone even if the path exists.
            return Err(controller_lost_error());
        }
        if read(&p.join("subsysnqn"))? != self.target.nqn
            || read(&p.join("transport"))? != transport(self.target.transport)
        {
            return Err(identity_error("controller identity changed"));
        }
        if read(&p.join("hostnqn"))? != self.host_nqn
            || read(&p.join("hostid"))? != uuid_string(self.host_id)
        {
            return Err(identity_error("controller host identity changed"));
        }
        let address = read(&p.join("address"))?;
        let mut traddr = None;
        let mut trsvcid = None;
        for field in address.split(',') {
            if let Some((k, v)) = field.split_once('=') {
                match k {
                    "traddr" => traddr = Some(v),
                    "trsvcid" => trsvcid = Some(v),
                    _ => {}
                }
            }
        }
        if traddr.and_then(|s| s.parse::<IpAddr>().ok())
            != self.target.address.parse::<IpAddr>().ok()
            || trsvcid.and_then(|s| s.parse::<u16>().ok()) != Some(self.target.service)
        {
            return Err(identity_error("controller endpoint mismatch"));
        }
        Ok(())
    }

    /// Waits, within `deadline`, until the pinned controller reports `live`.
    ///
    /// `nvme_sysfs_show_state` (drivers/nvme/host/sysfs.c, split out of
    /// core.c) reports `new`, `live`, `resetting`, `connecting`, `deleting`,
    /// `deleting (no IO)`, `dead`, or `unknown state`. A controller still
    /// connecting, resetting or starting (`new`) cannot serve a namespace open
    /// yet, and an unknown state is not proof of loss, so they keep waiting.
    /// The terminal states (`deleting`, `deleting (no IO)`, `dead`) end the
    /// wait immediately as the vanished-controller cause instead of polling
    /// until the operation deadline. Identity is re-verified on every pass, so
    /// a mismatch stays fatal, and a vanished sysfs entry stays the typed lost
    /// cause.
    pub(super) fn wait_live(&self, deadline: Instant) -> io::Result<()> {
        loop {
            remaining(deadline)?;
            self.verify()?;
            match attr(&self.pinned().join("state")) {
                Ok(state) if state == "live" => return Ok(()),
                Ok(state) if matches!(state.as_str(), "deleting" | "deleting (no IO)" | "dead") => {
                    return Err(controller_lost_error());
                }
                Ok(_) => {}
                Err(error) if vanished(&error) => return Err(controller_lost_error()),
                Err(error) => return Err(error),
            }
            // The same bounded poll the namespace scan uses: a namespace of a
            // controller that is still connecting may need the connect window.
            std::thread::sleep(remaining(deadline)?.min(Duration::from_millis(20)));
        }
    }

    /// Resolve the single namespace owned by this controller, then perform the
    /// block, NVMe identity, geometry, access and transport verification.
    pub(crate) fn resolve_namespace(
        &self,
        expected_nsid: u32,
        expected_uuid: [u8; 16],
        access: LiveNamespaceAccess,
        deadline: Instant,
    ) -> io::Result<LiveNamespaceBinding> {
        let (path, dev) =
            self.wait_for_namespace_watch_and_disk(expected_nsid, expected_uuid, deadline)?;
        if let Some(binding) = self
            .hooks
            .binding(self, expected_nsid, expected_uuid, access)
        {
            return binding;
        }
        let file = wait_for_device(
            "open namespace device",
            &path,
            &self.name,
            DeviceNode::Namespace,
            deadline,
            || self.verify(),
            || OpenOptions::new().read(true).open(&path),
        )?;
        let meta = file.metadata()?;
        if !meta.file_type().is_block_device() || sys::device_number(meta.rdev()) != dev {
            return Err(invalid("namespace device number mismatch"));
        }
        if access == LiveNamespaceAccess::ReadOnly {
            let readonly: libc::c_int = 1;
            // SAFETY: BLKROSET reads an initialized integer while fd is live.
            if unsafe { libc::ioctl(file.as_raw_fd(), 0x125d, &readonly) } < 0 {
                return Err(with_context(
                    "set namespace read-only",
                    &path,
                    io::Error::last_os_error(),
                ));
            }
        }
        drop(file);
        let binding = LiveNamespaceBinding {
            namespace_path: path,
            transport: self.target.transport,
            nqn: self.target.nqn.clone(),
            uuid: expected_uuid,
            nsid: expected_nsid,
            bytes: self.target.bytes,
            block_size: self.target.block_size,
            access,
        };
        let file = wait_for_device(
            "open verified namespace",
            &binding.namespace_path,
            &self.name,
            DeviceNode::Namespace,
            deadline,
            || self.verify(),
            || LiveNamespace::open_device(&binding),
        )?;
        let namespace = LiveNamespace::verify_opened_device(&binding, file)?;
        if access == LiveNamespaceAccess::ReadWrite && binding.transport == NvmeofTransport::Rdma {
            self.inline.admit_writer(
                &binding.nqn,
                &mut KernelProbe {
                    resolver: self,
                    file: &namespace.file,
                    namespace_path: &binding.namespace_path,
                    nsid: binding.nsid,
                    uuid: binding.uuid,
                    block_size: binding.block_size,
                    deadline,
                },
            )?;
        }
        drop(namespace);
        self.verify()?;
        Ok(binding)
    }

    /// Open the namespace event watch, or enter bounded-rescan degraded mode
    /// when the kernel cannot deliver block/NVMe uevents to this process.
    pub(super) fn open_namespace_watch(&self) -> Option<Box<dyn NamespaceWatch>> {
        let opened = match self.hooks.namespace_watch() {
            Some(factory) => factory(),
            None => {
                if !watch::uevents_reachable() {
                    Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "kernel uevents are not delivered to this process's user namespace",
                    ))
                } else {
                    watch::kernel_namespace_watch()
                }
            }
        };
        match opened {
            Ok(watch) => Some(watch),
            Err(error) => {
                watch::note_namespace_watch_degraded(&error.to_string());
                None
            }
        }
    }

    pub(super) fn wait_for_namespace_watch_and_disk(
        &self,
        expected_nsid: u32,
        expected_uuid: [u8; 16],
        deadline: Instant,
    ) -> io::Result<(PathBuf, String)> {
        let mut watch = self.open_namespace_watch();
        self.wait_for_namespace_disk(expected_nsid, expected_uuid, deadline, watch.as_deref_mut())
    }

    /// Wait for this controller's expected namespace disk and return its
    /// `/dev` path and sysfs device number. Every pass proves the pinned
    /// controller is still `live`; a vanish is the typed lost cause and fails
    /// immediately. With a kernel watch between passes it blocks until a
    /// namespace/controller event or the operation deadline; when the watch is
    /// unavailable it rescans with exponential backoff capped at 20 ms until
    /// the operation deadline. There is no fixed appear window. A disk that
    /// stays away makes it ask the controller to scan again, see
    /// [`NamespaceRescan`].
    pub(super) fn wait_for_namespace_disk(
        &self,
        expected_nsid: u32,
        expected_uuid: [u8; 16],
        deadline: Instant,
        watch: Option<&mut (dyn NamespaceWatch + 'static)>,
    ) -> io::Result<(PathBuf, String)> {
        let mut rescan = NamespaceRescan::new();
        self.scan_until_namespace_disk(expected_nsid, expected_uuid, deadline, watch, &mut rescan)
            .map_err(|error| rescan.explain(error))
    }

    pub(super) fn scan_until_namespace_disk(
        &self,
        expected_nsid: u32,
        expected_uuid: [u8; 16],
        deadline: Instant,
        mut watch: Option<&mut (dyn NamespaceWatch + 'static)>,
        rescan: &mut NamespaceRescan,
    ) -> io::Result<(PathBuf, String)> {
        let mut backoff = Duration::from_millis(1);
        loop {
            remaining(deadline).map_err(|_| namespace_appear_timeout())?;
            // A leftover controller from a killed process can read live while
            // the kernel still connects its replacement; wait for readiness
            // instead of letting its disk reach the verify and fail fatally.
            if let Err(error) = self.wait_live(deadline) {
                if error.kind() == io::ErrorKind::TimedOut {
                    return Err(namespace_appear_timeout());
                }
                return Err(error);
            }
            if let Some(known) = self.indexed_disk(expected_nsid, expected_uuid)? {
                return Ok(known);
            }
            let ctrl = std::fs::canonicalize(self.pinned()).map_err(lost_if_vanished)?;
            let mut candidates = self.scan_disks(&ctrl, expected_nsid, expected_uuid)?;
            if candidates.len() > 1 {
                return Err(invalid("ambiguous namespace"));
            }
            if let Some(candidate) = candidates.pop() {
                return Ok(candidate);
            }
            // Prove the controller is still alive before blocking; a vanish
            // during the scan fails fast as the lost-controller cause.
            if let Err(error) = self.wait_live(deadline) {
                if error.kind() == io::ErrorKind::TimedOut {
                    return Err(namespace_appear_timeout());
                }
                return Err(error);
            }
            rescan.request_if_due(&self.pinned());
            match watch.as_deref_mut() {
                Some(watch) => {
                    let wake = rescan.wake_by(deadline);
                    match watch.wait(&self.name, wake) {
                        Ok(()) => backoff = Duration::from_millis(1),
                        // The next request is due, not the deadline.
                        Err(error)
                            if error.kind() == io::ErrorKind::TimedOut && wake < deadline => {}
                        Err(error) => return Err(error),
                    }
                }
                None => {
                    let wait = remaining(deadline)
                        .map_err(|_| namespace_appear_timeout())?
                        .min(backoff);
                    std::thread::sleep(wait);
                    backoff = (backoff * 2).min(Duration::from_millis(20));
                }
            }
        }
    }

    /// The indexed disk of `nsid`, if its attributes still name the expected
    /// namespace. A stale entry is dropped and the caller scans.
    pub(super) fn indexed_disk(
        &self,
        nsid: u32,
        uuid: [u8; 16],
    ) -> io::Result<Option<(PathBuf, String)>> {
        let known = self.disk_index()?.by_nsid.get(&nsid).cloned();
        let Some((name, p)) = known else {
            return Ok(None);
        };
        let uuid = uuid_string(uuid);
        let current = scan_attribute(&p.join("nsid"))?.is_some_and(|id| id.parse() == Ok(nsid))
            && scan_attribute(&p.join("uuid"))?.is_some_and(|actual| actual == uuid)
            && scan_attribute(&p.join("wwid"))?.is_some_and(|wwid| wwid == format!("uuid.{uuid}"));
        let dev = if current {
            scan_attribute(&p.join("dev"))?
        } else {
            None
        };
        if dev.is_none() {
            self.disk_index()?.by_nsid.remove(&nsid);
        }
        Ok(dev.map(|dev| (Path::new("/dev").join(name), dev)))
    }

    /// Scan for this controller's disks, index all of them, and return the ones
    /// that are the expected namespace.
    pub(super) fn scan_disks(
        &self,
        ctrl: &Path,
        expected_nsid: u32,
        expected_uuid: [u8; 16],
    ) -> io::Result<Vec<(PathBuf, String)>> {
        let prefix = self.disk_index()?.prefix.clone();
        let disks = owned_visible_disks(&self.block_root, ctrl, &self.name, |name| {
            prefix
                .as_ref()
                .is_none_or(|prefix| name.starts_with(prefix))
        })
        .map_err(lost_if_vanished)?;
        let mut candidates = Vec::new();
        for OwnedDisk { name, sysfs: p, .. } in disks {
            let Some(nsid) = scan_attribute(&p.join("nsid"))? else {
                continue;
            };
            let nsid = nsid
                .parse::<u32>()
                .map_err(|_| invalid("invalid namespace id"))?;
            {
                let mut index = self.disk_index()?;
                if index.prefix.is_none() {
                    index.prefix = name.rfind('n').map(|end| name[..=end].to_owned());
                }
                index.by_nsid.insert(nsid, (name.clone(), p.clone()));
            }
            if nsid != expected_nsid {
                continue;
            }
            let Some(actual_uuid) = scan_attribute(&p.join("uuid"))? else {
                continue;
            };
            let Some(wwid) = scan_attribute(&p.join("wwid"))? else {
                continue;
            };
            let uuid = uuid_string(expected_uuid);
            if actual_uuid != uuid || wwid != format!("uuid.{uuid}") {
                return Err(invalid("namespace UUID mismatch"));
            }
            let Some(dev) = scan_attribute(&p.join("dev"))? else {
                continue;
            };
            candidates.push((Path::new("/dev").join(name), dev));
        }
        Ok(candidates)
    }

    pub(super) fn disk_index(&self) -> io::Result<MutexGuard<'_, DiskIndex>> {
        self.disks
            .lock()
            .map_err(|_| invalid("namespace disk index poisoned"))
    }

    /// Locks every visible namespace disk of this controller for teardown. A
    /// controller already gone has no paths left whose removal a scan could race.
    pub(super) fn lock_owned_disks(&self, deadline: Instant) -> io::Result<Vec<File>> {
        let controller = self.controller_root.join(&self.name);
        if original_removed(&controller, self.device, self.inode)? {
            return Ok(Vec::new());
        }
        let ctrl = match std::fs::canonicalize(self.pinned()) {
            Ok(path) => path,
            Err(error) if vanished(&error) => return Ok(Vec::new()),
            Err(error) => {
                return Err(with_context("resolve owned controller", &controller, error));
            }
        };
        lock_controller_disks(
            &self.block_root,
            Path::new("/dev"),
            &ctrl,
            &self.name,
            deadline,
        )
    }
}
