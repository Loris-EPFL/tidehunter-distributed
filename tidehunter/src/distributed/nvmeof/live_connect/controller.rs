use super::*;

pub(super) fn connect_options(
    target: &LiveConnectTarget,
    host_nqn: &str,
    host_id: [u8; 16],
    keep_alive_tmo: u32,
) -> String {
    let geometry = target.geometry;
    format!(
        "nqn={},transport={},traddr={},trsvcid={},hostnqn={},hostid={},ctrl_loss_tmo=0,keep_alive_tmo={},nr_io_queues={},queue_size={}",
        target.nqn,
        transport_name(target.transport),
        target.address,
        target.service,
        host_nqn,
        uuid_string(host_id),
        keep_alive_tmo,
        geometry.io_queues,
        geometry.queue_size
    )
}

pub(super) fn write_connect_options(control: &mut impl Write, options: &str) -> io::Result<()> {
    control
        .write_all(options.as_bytes())
        .map_err(fabrics_connect_error)
}

/// Fresh-path fabrics identity validation. Adoption runs the same check first,
/// so a bad request can never retire an existing controller.
fn validate_connect_target(
    target: &LiveConnectTarget,
    host_nqn: &str,
    host_id: [u8; 16],
) -> io::Result<()> {
    target.geometry.validate_archive().map_err(invalid)?;
    if !valid_nqn(&target.nqn)
        || !valid_nqn(host_nqn)
        || host_id == [0; 16]
        || target.uuid == [0; 16]
        || target.nsid == 0
        || target.service == 0
        || target.address.parse::<IpAddr>().is_err()
    {
        return Err(invalid("invalid fabrics identity"));
    }
    Ok(())
}

/// Operator-visible fail-stop: a controller for this exact identity exists but
/// no durable intent authorizes adopting it, so only an operator can resolve it.
pub(super) fn unowned_identity(target: &LiveConnectTarget, host_nqn: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "unowned NVMe controller for {} at {}:{} with host {}; refusing to create a second controller",
            target.nqn, target.address, target.service, host_nqn
        ),
    )
}

impl LiveController {
    /// Controller instance returned by the Linux fabrics control response.
    pub fn instance(&self) -> u32 {
        self.instance
    }

    /// Creates a distinct controller with explicit host identity. The kernel's
    /// control response, not a sysfs inventory difference, establishes ownership.
    ///
    /// A durable intent's live controller is reused, so an abrupt coordinator
    /// exit does not tear down a healthy one, but only when the intent records
    /// the `owner_incarnation` this connect is made against: another owner
    /// process may have replaced the target it names. A different or unknown
    /// incarnation is retired with its intent before the fresh connect, and so
    /// is a declined adoption. `None` (fixtures, admin users) adopts any.
    pub(super) fn connect(
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<(Self, LiveNamespaceBinding)> {
        // Reject an invalid request before it can be compared against a durable
        // intent: a bad request must not retire a healthy controller.
        validate_connect_target(target, host_nqn, host_id)?;
        if registry.adopts() {
            if owner_incarnation.is_none()
                || registry.intent_matches_owner(target, host_nqn, host_id, owner_incarnation)?
            {
                match registry.try_adopt_controller(target, host_nqn, host_id, deadline) {
                    Ok(Some(mut controller)) => match controller.resolve_verified(access, deadline)
                    {
                        Ok(binding) => return Ok((controller, binding)),
                        Err(error) => {
                            let cleanup =
                                controller.disconnect_inner(Instant::now() + CLEANUP_TIMEOUT);
                            if cleanup.is_err() {
                                return Err(connect_error_after_cleanup(error, cleanup));
                            }
                        }
                    },
                    Ok(None) => {}
                    Err(error) => return Err(error),
                }
            } else {
                // Another or unknown owner: retire the identity (counting what
                // an adoption would have kept) before the fresh connect.
                registry.retire_identity(target, host_nqn, host_id, deadline)?;
            }
        }
        // Twice at most: a controller that dies in its in-capsule probe marks
        // the subsystem, and the next one is limited before it is probed. It
        // takes the mark, so a later connect tries the full size again.
        loop {
            let capped = registry.write_capped(&target.nqn)?;
            let mut controller = Self::connect_controller(
                registry,
                target,
                host_nqn,
                host_id,
                owner_incarnation,
                deadline,
            )?;
            match controller.resolve_verified(access, deadline) {
                Ok(binding) => return Ok((controller, binding)),
                Err(error) => {
                    let cleanup = controller.disconnect_inner(Instant::now() + CLEANUP_TIMEOUT);
                    if cleanup.is_err() || capped || !registry.write_capped(&target.nqn)? {
                        return Err(connect_error_after_cleanup(error, cleanup));
                    }
                }
            }
        }
    }

    /// Establish and verify the owned controller without resolving a namespace
    /// block device. Write protection runs admin commands on this controller;
    /// only the data path needs the namespace, so a subsystem shared with
    /// another host's controller must not block it.
    pub(in crate::distributed::nvmeof) fn connect_controller(
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<Self> {
        match Self::connect_controller_once(
            registry,
            target,
            host_nqn,
            host_id,
            owner_incarnation,
            deadline,
        ) {
            Ok(controller) => Ok(controller),
            Err(error) if already_connected(&error) => {
                // One bounded reconcile, then retry once only when the kernel
                // no longer tracks any controller for this identity.
                if let Some(failure) =
                    registry.already_connected_outcome(target, host_nqn, host_id, deadline)?
                {
                    return Err(failure);
                }
                Self::connect_controller_once(
                    registry,
                    target,
                    host_nqn,
                    host_id,
                    owner_incarnation,
                    deadline,
                )
            }
            Err(error) => Err(error),
        }
    }

    fn connect_controller_once(
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<Self> {
        Self::connect_controller_once_with_clock(
            registry,
            target,
            host_nqn,
            host_id,
            owner_incarnation,
            deadline,
            || registry.inner.hooks.now(),
        )
    }

    pub(super) fn connect_controller_once_with_clock(
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
        mut now: impl FnMut() -> Instant,
    ) -> io::Result<Self> {
        validate_connect_target(target, host_nqn, host_id)?;
        remaining_at(deadline, now())?;
        let intent = Intent {
            target: target.clone(),
            host_nqn: host_nqn.to_owned(),
            host_id,
            owner_incarnation,
        };
        let intent_path = registry.reserve(&intent)?;
        // `reserve` persists the intent with blocking fsyncs and has no
        // deadline of its own. If the caller's deadline elapsed while it ran,
        // roll the reservation back and return the deadline error: no worker
        // exists yet, so this is not a worker-uncertain outcome.
        if let Err(error) = remaining_at(deadline, now()) {
            registry.remove_intent(&intent_path)?;
            return Err(error);
        }
        registry.inner.hooks.after_reserve()?;
        // Kept after the worker takes its own copy: an `-EALREADY` means no
        // controller was created and the durable intent must not block the
        // bounded retry.
        let intent_cleanup = intent_path.clone();
        let worker_registry = registry.clone();
        let target_copy = intent.target;
        let worker_host_nqn = intent.host_nqn;
        // What a late return needs to remove what it left.
        let (late_target, late_host_nqn) = (target_copy.clone(), worker_host_nqn.clone());
        let late_registry = registry.clone();
        let late = LateConnect::default();
        let late_slot = Arc::clone(&late);
        let (tx, rx) = mpsc::sync_channel(0);
        let spawned = registry.inner.hooks.spawn_worker().and_then(|()| {
            std::thread::Builder::new()
                .name("nvme-connect".into())
                .spawn(move || {
                    let hooked = worker_registry.inner.hooks.connect_worker(
                        &worker_registry,
                        &intent_path,
                        &target_copy,
                    );
                    let result = hooked.unwrap_or_else(|| {
                        Self::create(
                            target_copy,
                            worker_host_nqn,
                            host_id,
                            worker_registry,
                            intent_path,
                        )
                    });
                    if let Err(mpsc::SendError(result)) = tx.send(result) {
                        // The caller stopped waiting. Remove what this connect
                        // left and report it, which ends the pool's block.
                        let returned = Self::settle_late_connect(
                            result,
                            &late_registry,
                            &late_target,
                            &late_host_nqn,
                            host_id,
                        );
                        // The only writer of this slot.
                        let _ = late_slot.set(returned);
                    }
                })
        });
        // No worker ran, so no controller can exist.
        if let Err(error) = spawned {
            registry.remove_intent(&intent_cleanup)?;
            return Err(error);
        }
        // The worker exists from here on: a timeout is a worker whose outcome
        // is unknown, not a connect that completed without effect. Recompute
        // the wait after spawn, so thread startup time is charged to the
        // caller's deadline.
        let wait = remaining_at(deadline, now())
            .map_err(|error| worker_uncertain_error(error.kind(), &late))?;
        let mut controller = match rx.recv_timeout(wait) {
            Ok(Ok(controller)) => controller,
            Ok(Err(error)) => {
                if already_connected(&error) {
                    registry.remove_intent(&intent_cleanup)?;
                    return Err(error);
                }
                if fabrics_write_failed(&error) {
                    match registry.resolve_definitive_connect_failure(target, host_nqn, host_id) {
                        Ok(true) => return Err(transient_fabrics_rejection(error)),
                        // A controller exists or sysfs could not prove absence:
                        // keep the durable intent so the pool keeps its quarantine.
                        Ok(false) | Err(_) => return Err(ambiguous_fabrics_failure(error)),
                    }
                }
                return Err(error);
            }
            // The worker may still create a controller: its intent must stay
            // sealed until it returns, not be cleared by a recovery retry.
            Err(mpsc::RecvTimeoutError::Timeout) => {
                return Err(worker_uncertain_error(io::ErrorKind::TimedOut, &late));
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(worker_uncertain_error(io::ErrorKind::InvalidData, &late));
            }
        };
        match controller.verify_queue_geometry() {
            Ok(()) => {
                controller.log_fewer_queues();
                Ok(controller)
            }
            Err(error) => Err(connect_error_after_cleanup(
                error,
                controller.disconnect_inner(Instant::now() + CLEANUP_TIMEOUT),
            )),
        }
    }

    /// Remove the controller and intent of a connect that returned after its
    /// caller gave up.
    fn settle_late_connect(
        result: io::Result<Self>,
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> LateReturn {
        let gone = match result {
            Ok(mut controller) => controller
                .disconnect_inner(Instant::now() + CLEANUP_TIMEOUT)
                .map_err(|error| {
                    eprintln!("late NVMe controller cleanup failed; intent kept: {error}");
                })
                .is_ok(),
            // `-EALREADY` created no controller; a rejected fabrics write
            // may prove the same.
            Err(error) if fabrics_write_failed(&error) && !already_connected(&error) => matches!(
                registry.resolve_definitive_connect_failure(target, host_nqn, host_id),
                Ok(true)
            ),
            Err(_) => matches!(registry.has_intent(&target.nqn, host_nqn), Ok(false)),
        };
        if gone {
            LateReturn::Gone
        } else {
            LateReturn::MayRemain
        }
    }

    pub(super) fn create(
        target: LiveConnectTarget,
        host_nqn: String,
        host_id: [u8; 16],
        registry: LiveConnectionRegistry,
        intent_path: PathBuf,
    ) -> io::Result<Self> {
        if let Some(errno) = registry.inner.hooks.control_write_errno() {
            return Err(fabrics_connect_error(io::Error::from_raw_os_error(errno)));
        }
        let mut control = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/nvme-fabrics")
            .map_err(|error| {
                with_context(
                    "open fabrics control",
                    Path::new("/dev/nvme-fabrics"),
                    error,
                )
            })?;
        let keep_alive_tmo = registry.keep_alive_tmo();
        let options = connect_options(&target, &host_nqn, host_id, keep_alive_tmo);
        write_connect_options(&mut control, &options)?;
        let mut response = String::new();
        control.read_to_string(&mut response).map_err(|error| {
            with_context(
                "read fabrics response",
                Path::new("/dev/nvme-fabrics"),
                error,
            )
        })?;
        let instance = response
            .trim()
            .split(',')
            .find_map(|part| part.strip_prefix("instance="))
            .ok_or_else(|| invalid("missing fabrics controller instance"))?
            .parse::<u32>()
            .map_err(|_| invalid("invalid fabrics controller instance"))?;
        let name = format!("nvme{instance}");
        let controller_path = Path::new("/sys/class/nvme").join(&name);
        let directory = File::open(&controller_path).map_err(|error| {
            with_context("open owned controller sysfs", &controller_path, error)
        })?;
        let metadata = directory.metadata()?;
        let controller = Self {
            resolver: Arc::new(LiveNamespaceResolver {
                target,
                host_nqn,
                host_id,
                name,
                directory,
                inode: metadata.ino(),
                device: metadata.dev(),
                queue: OnceLock::new(),
                controller_root: PathBuf::from("/sys/class/nvme"),
                block_root: PathBuf::from("/sys/class/block"),
                udev_queue: PathBuf::from("/run/udev/queue"),
                keep_alive_tmo,
                disks: Mutex::default(),
                inline: InlineGate::new(registry.inner.write_capped.clone()),
                hooks: Default::default(),
            }),
            instance,
            deletion: DeletionState::NotStarted,
            registry,
            intent_path,
            teardown_locks: Vec::new(),
            hooks: Default::default(),
        };
        if let Err(error) = controller.verify() {
            // An identity mismatch cannot authorize deletion of this object.
            return Err(with_context(
                "verify owned controller",
                &controller_path,
                error,
            ));
        }
        Ok(controller)
    }
}

impl LiveController {
    pub(super) fn pinned(&self) -> PathBuf {
        self.resolver.pinned()
    }

    pub(super) fn verify(&self) -> io::Result<()> {
        self.resolver.verify()
    }

    pub(crate) fn resolver(&self) -> Arc<LiveNamespaceResolver> {
        self.resolver.clone()
    }

    pub fn resolve_verified(
        &mut self,
        access: LiveNamespaceAccess,
        deadline: Instant,
    ) -> io::Result<LiveNamespaceBinding> {
        self.resolver.resolve_namespace(
            self.resolver.target.nsid,
            self.resolver.target.uuid,
            access,
            deadline,
        )
    }

    pub(super) fn verify_queue_geometry(&self) -> io::Result<()> {
        self.verify()?;
        self.record_queue_geometry(&self.pinned())?;
        self.verify()
    }

    /// Say so when the host or the target gave fewer queues than asked.
    fn log_fewer_queues(&self) {
        let target = &self.resolver.target;
        let asked = target.geometry.io_queues;
        if let Some(&(queue_count, _)) = self.resolver.queue.get()
            && queue_count <= asked
        {
            eprintln!(
                "live NVMe controller {} ({}): {} of {asked} I/O queues granted; reads use those (`archive_io_queues` sets the count)",
                self.resolver.name,
                target.nqn,
                queue_count - 1,
            );
        }
    }

    /// Checks the geometry under `path` and keeps what it observed. Recorded
    /// once per controller lifetime: a reconnect creates a new resolver.
    pub(super) fn record_queue_geometry(&self, path: &Path) -> io::Result<()> {
        let floor = self.registry.inner.io_queue_floor;
        let observed = verify_queue_geometry(path, self.resolver.target.geometry, floor)?;
        self.resolver
            .queue
            .set(observed)
            .map_err(|_| invalid("controller queue geometry recorded twice"))
    }
}
