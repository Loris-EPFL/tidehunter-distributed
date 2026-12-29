use super::*;

impl LiveConnectionRegistry {
    pub(in super::super) fn reconcile(&self) -> io::Result<()> {
        match self.inner.mode {
            RegistryMode::Retire => self.reconcile_retire(),
            RegistryMode::Adopt => self.reconcile_adopt(),
        }
    }

    /// Retire one intent's matching controllers and remove the intent. Shared
    /// by the whole-registry reconcile and the `-EALREADY` bounded reconcile.
    ///
    /// With `classify`, each controller is classified on the same pinned
    /// `ControllerMatch` it is retired from: live, queue-geometry-verified and
    /// the intent target compatible with the caller. The adoptable count rises
    /// only after that controller's retirement succeeds, so it can never name
    /// a controller the retirement did not process.
    pub(super) fn reconcile_retire_intent(
        &self,
        intent_path: &Path,
        intent: &Intent,
        deadline: Instant,
        classify: bool,
        compatible: bool,
    ) -> io::Result<RecoveryRetirements> {
        let mut counts = RecoveryRetirements::default();
        for controller in self.matching_controllers(intent)? {
            remaining(deadline)?;
            let adoptable = self.retire_match(
                intent_path,
                intent,
                controller,
                classify && compatible,
                deadline,
                false,
            )?;
            counts.retired += 1;
            if adoptable {
                counts.adoptable += 1;
            }
        }
        self.remove_intent(intent_path)?;
        Ok(counts)
    }

    /// Verifies and retires one controller of `intent`; an error names it. With
    /// `classify`, returns whether the pool could have adopted it. With
    /// `udev_settled` the caller waited for udev for its whole batch.
    pub(super) fn retire_match(
        &self,
        intent_path: &Path,
        intent: &Intent,
        controller: ControllerMatch,
        classify: bool,
        deadline: Instant,
        udev_settled: bool,
    ) -> io::Result<bool> {
        let may_adopt = classify && controller.state == "live";
        let mut owned = self.controller_from_match(
            intent.target.clone(),
            &intent.host_nqn,
            intent.host_id,
            controller,
            intent_path.to_owned(),
        );
        let retire = |owned: &mut LiveController| {
            owned.verify()?;
            let adoptable = may_adopt && owned.verify_queue_geometry().is_ok();
            let state = attr(&owned.pinned().join("state"))?;
            if matches!(state.as_str(), "deleting" | "deleting (no IO)" | "dead") {
                owned.deletion = DeletionState::Initiated;
            }
            owned.retire_with_udev_settle(deadline, udev_settled)?;
            Ok(adoptable)
        };
        retire(&mut owned).or_else(|error| {
            let resolver = &owned.resolver;
            let path = self.inner.controller_root.join(&resolver.name);
            // The kernel also removes controllers on its own; one that is gone
            // needs nothing.
            if original_removed(&path, resolver.device, resolver.inode)? {
                return Ok(false);
            }
            let operation = format!("remove the controller of {}", intent.target.nqn);
            Err(with_context(&operation, &path, error))
        })
    }

    fn reconcile_retire(&self) -> io::Result<()> {
        self.retire_side_by_side(self.intents()?)
    }

    /// Keep one live controller per intent and retire every other match. The
    /// kept controller is left untouched and its intent stays durable.
    fn reconcile_adopt(&self) -> io::Result<()> {
        for (path, intent) in self.intents()? {
            let _ = self.keep_one_matching_controller(&path, &intent, self.removal_deadline())?;
        }
        Ok(())
    }

    /// Retire every durable intent whose target NQN matches `predicate` and
    /// its matching controllers, regardless of whether this process published
    /// or adopted the intent. Used at open to disconnect previous-epoch
    /// archive controllers that the owner has already removed.
    pub(crate) fn retire_intents_where(&self, predicate: impl Fn(&str) -> bool) -> io::Result<()> {
        let mut intents = self.intents()?;
        intents.retain(|(_, intent)| predicate(&intent.target.nqn));
        self.retire_side_by_side(intents)
    }

    /// Clean-close cleanup: retire durable intents and controllers left by
    /// earlier processes that this process never adopted. Intents this process
    /// published or adopted stay owned by the normal disconnect path.
    pub(crate) fn retire_unowned_intents(&self) -> io::Result<()> {
        if self.inner.mode != RegistryMode::Adopt {
            return Ok(());
        }
        let own = self
            .inner
            .own_intents
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?
            .clone();
        let adopted = self
            .inner
            .adopted_intents
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?
            .clone();
        let mut intents = self.intents()?;
        intents.retain(|(path, _)| !own.contains(path) && !adopted.contains(path));
        self.retire_side_by_side(intents)
    }

    pub(super) fn keep_one_matching_controller(
        &self,
        intent_path: &Path,
        intent: &Intent,
        deadline: Instant,
    ) -> io::Result<bool> {
        let matches = self.matching_controllers(intent)?;
        let mut kept = false;
        for candidate in matches {
            remaining(deadline)?;
            let live = candidate.state == "live";
            let mut controller = self.controller_from_match(
                intent.target.clone(),
                &intent.host_nqn,
                intent.host_id,
                candidate,
                intent_path.to_owned(),
            );
            if !kept
                && live
                && controller.verify().is_ok()
                && controller.verify_queue_geometry().is_ok()
            {
                kept = true;
                // Drop without retiring: this is the controller the pool keeps.
                continue;
            }
            controller.retire(deadline)?;
        }
        if kept {
            Ok(true)
        } else {
            self.remove_intent(intent_path)?;
            Ok(false)
        }
    }

    /// Keep or remove only the intents of one identity. The `-EALREADY`
    /// fallback uses this so it can never touch another subsystem's in-flight
    /// connect in the same registry.
    fn reconcile_identity(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        deadline: Instant,
    ) -> io::Result<()> {
        for (path, intent) in self.identity_intents(target, host_nqn, host_id)? {
            remaining(deadline)?;
            match self.inner.mode {
                RegistryMode::Retire => {
                    self.reconcile_retire_intent(&path, &intent, deadline, false, false)?;
                }
                RegistryMode::Adopt => {
                    let _ = self.keep_one_matching_controller(&path, &intent, deadline)?;
                }
            }
        }
        Ok(())
    }

    /// Retire the intent and every controller of one identity before a fresh
    /// connect. A recovery that may not adopt must not reuse a controller an
    /// earlier owner incarnation left behind, and the durable intent would
    /// otherwise block `reserve`. Returns the controllers retired from intents that
    /// predate this registry process; an intent this process published is
    /// recovery of its own failed connect and is not counted.
    pub(in super::super) fn retire_identity(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        deadline: Instant,
    ) -> io::Result<RecoveryRetirements> {
        let mut outcome = RecoveryRetirements::default();
        for (path, intent) in self.identity_intents(target, host_nqn, host_id)? {
            remaining(deadline)?;
            // An intent this process published belongs to a connect attempt of
            // this open. Retiring it is recovery of our own failure, not
            // evidence that a previous incarnation left a controller behind.
            let own = self.own_intent(&path);
            let compatible = intent.target.nqn == target.nqn
                && intent.target.address == target.address
                && intent.target.service == target.service
                && intent.target.transport == target.transport
                && intent.target.geometry == target.geometry;
            let counts =
                self.reconcile_retire_intent(&path, &intent, deadline, !own, compatible)?;
            if !own {
                outcome.retired += counts.retired;
                outcome.adoptable += counts.adoptable;
            }
        }
        if outcome.retired > 0 {
            self.inner
                .retired_leftover_controllers
                .fetch_add(outcome.retired as u64, Ordering::Relaxed);
        }
        if outcome.adoptable > 0 {
            self.inner
                .retired_adoptable_leftovers
                .fetch_add(outcome.adoptable as u64, Ordering::Relaxed);
        }
        Ok(outcome)
    }

    /// Controllers a fresh recovery acquisition retired from intents that
    /// predate this registry process.
    pub(crate) fn retired_leftover_controllers(&self) -> u64 {
        self.inner
            .retired_leftover_controllers
            .load(Ordering::Relaxed)
    }

    /// Of those retired controllers, how many the Adopt path would have adopted.
    pub(crate) fn retired_adoptable_leftovers(&self) -> u64 {
        self.inner
            .retired_adoptable_leftovers
            .load(Ordering::Relaxed)
    }

    /// Whether a controller with this subsystem and host identity remains in
    /// the kernel. `deleting` and `dead` controllers do not block a connect;
    /// everything else does, including `connecting` and `resetting`.
    pub(super) fn has_identity_controller(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> io::Result<bool> {
        let intent = Intent {
            target: target.clone(),
            host_nqn: host_nqn.to_owned(),
            host_id,
            // Identity matching only; this probe owns no intent.
            owner_incarnation: None,
        };
        Ok(self
            .matching_controllers(&intent)?
            .into_iter()
            .any(|m| !matches!(m.state.as_str(), "deleting" | "deleting (no IO)" | "dead")))
    }

    /// One bounded reconcile after `-EALREADY`. `Ok(None)` means no controller
    /// for the identity remains and the caller may retry the connect once; the
    /// typed error is the operator-visible fail-stop when one remains. The
    /// reconcile never runs past the caller's acquisition deadline.
    pub(in super::super) fn already_connected_outcome(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        deadline: Instant,
    ) -> io::Result<Option<io::Error>> {
        let deadline = deadline.min(Instant::now() + CLEANUP_TIMEOUT);
        remaining(deadline)?;
        self.reconcile_identity(target, host_nqn, host_id, deadline)?;
        remaining(deadline)?;
        if self.has_identity_controller(target, host_nqn, host_id)? {
            return Ok(Some(unowned_identity(target, host_nqn)));
        }
        Ok(None)
    }

    /// Every controller whose sysfs identity matches `intent`, lowest instance
    /// first. Identity is `subsysnqn`, `hostnqn` and `hostid`, exactly what the
    /// kernel uses to reject a duplicate connect.
    pub(super) fn matching_controllers(&self, intent: &Intent) -> io::Result<Vec<ControllerMatch>> {
        let entries = match std::fs::read_dir(&self.inner.controller_root) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let mut matches = Vec::new();
        for controller in entries {
            let controller = controller?;
            let name = controller.file_name();
            let Some(name) = name.to_str() else { continue };
            if !controller_name(name) {
                continue;
            }
            let path = controller.path();
            let directory = match File::open(&path) {
                Ok(directory) => directory,
                Err(error) if vanished(&error) => continue,
                Err(error) => return Err(with_context("open controller sysfs", &path, error)),
            };
            let Some(nqn) = controller_attribute(&path, &directory, "subsysnqn")? else {
                continue;
            };
            if nqn != intent.target.nqn {
                continue;
            }
            let Some(host_nqn) = controller_attribute(&path, &directory, "hostnqn")? else {
                continue;
            };
            let Some(host_id) = controller_attribute(&path, &directory, "hostid")? else {
                continue;
            };
            if host_nqn != intent.host_nqn || host_id != uuid_string(intent.host_id) {
                continue;
            }
            let Some(state) = controller_attribute(&path, &directory, "state")? else {
                continue;
            };
            let metadata = directory.metadata()?;
            let instance = name
                .strip_prefix("nvme")
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| invalid("invalid controller instance"))?;
            matches.push(ControllerMatch {
                name: name.to_owned(),
                directory,
                inode: metadata.ino(),
                device: metadata.dev(),
                instance,
                state,
            });
        }
        matches.sort_unstable_by_key(|m| m.instance);
        Ok(matches)
    }

    pub(super) fn controller_from_match(
        &self,
        target: LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        m: ControllerMatch,
        intent_path: PathBuf,
    ) -> LiveController {
        let deletion = if matches!(m.state.as_str(), "deleting" | "deleting (no IO)" | "dead") {
            DeletionState::Initiated
        } else {
            DeletionState::NotStarted
        };
        LiveController {
            resolver: Arc::new(LiveNamespaceResolver {
                target,
                host_nqn: host_nqn.to_owned(),
                host_id,
                name: m.name,
                directory: m.directory,
                inode: m.inode,
                device: m.device,
                queue: OnceLock::new(),
                controller_root: self.inner.controller_root.clone(),
                block_root: PathBuf::from("/sys/class/block"),
                udev_queue: self.inner.udev_queue.clone(),
                keep_alive_tmo: self.inner.keep_alive_tmo,
                disks: Mutex::default(),
                inline: InlineGate::new(self.inner.write_capped.clone()),
                hooks: Default::default(),
            }),
            instance: m.instance,
            deletion,
            registry: self.clone(),
            intent_path,
            teardown_locks: Vec::new(),
            hooks: Default::default(),
        }
    }
}
