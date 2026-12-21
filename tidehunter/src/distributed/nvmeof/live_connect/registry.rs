use super::*;

/// Whether opening or reconciling the registry retires recorded controllers
/// or keeps one live controller per intent for the client pool to adopt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RegistryMode {
    /// Delete every recorded controller before returning. Commissioning and
    /// other admin-only users own no namespace I/O and must not inherit a
    /// previous process's controller.
    Retire,
    /// Keep the one live controller that matches a durable intent so a client
    /// pool can reuse it after an abrupt coordinator exit.
    Adopt,
}

/// Retirement outcome of one fresh recovery identity.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct RecoveryRetirements {
    /// Controllers retired from intents that predate this registry process.
    pub retired: usize,
    /// Of those, controllers the pre-existing Adopt path would have adopted:
    /// the intent's target is compatible with the caller's and the controller
    /// was live, identity-verified and queue-geometry-verified.
    pub adoptable: usize,
}

/// Identity group key: subsystem NQN, host NQN and host ID.
type IdentityKey = (String, String, [u8; 16]);

/// State protected by the existing admission lock.
#[derive(Default)]
pub(super) struct AdmissionState {
    /// Controller sysfs names this process owns, keyed by the intent path
    /// that created or adopted them. A path adoption never takes a controller
    /// another path already owns.
    claimed_controllers: std::collections::HashMap<PathBuf, String>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct Intent {
    pub(super) target: LiveConnectTarget,
    pub(super) host_nqn: String,
    pub(super) host_id: [u8; 16],
    /// Owner incarnation the controller was created against. `None` means the
    /// intent predates this field (or an admin/fixture connect); a recovery
    /// treats it as unknown and never adopts.
    #[serde(default)]
    pub(super) owner_incarnation: Option<[u8; 16]>,
    /// Archive controller path index. One intent exists per path of an
    /// identity group; `target.path` carries the same value.
    #[serde(default)]
    pub(super) path: u32,
}

/// Test-only gate that holds a connect worker before it creates a controller,
/// so a caller can time out while the worker is still alive.
#[cfg(test)]
pub(super) struct WorkerPause {
    entered: std::sync::mpsc::SyncSender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

/// A pre-existing intent kept by `enforce_adopt_budget` with the resources
/// its live controller consumes until the pool adopts or retires it.
struct KeptAdoptIntent {
    intent: Intent,
    resources: (u64, u64),
}

/// One controller whose sysfs identity matches an intent, read through a
/// pinned directory so a reused `nvmeN` number cannot be adopted.
struct ControllerMatch {
    name: String,
    directory: File,
    inode: u64,
    device: u64,
    instance: u32,
    state: String,
}

pub(super) struct RegistryInner {
    pub(super) directory: PathBuf,
    /// Controller sysfs root; injectable for fixture tests.
    pub(super) controller_root: PathBuf,
    /// systemd-udevd queue path; injectable for fixture tests.
    pub(super) udev_queue: PathBuf,
    pub(super) mode: RegistryMode,
    /// The keep-alive every connect through this registry requests.
    pub(super) keep_alive_tmo: u32,
    pub(super) _lock: File,
    pub(super) admission: Mutex<AdmissionState>,
    pub(super) uncertain: AtomicBool,
    /// Controllers retired whose durable intent predates this registry
    /// process. The recovery evidence exposes it, so a reopen proves it
    /// removed the controller the previous incarnation left; an intent this
    /// process created and then failed does not count.
    pub(super) retired_leftover_controllers: std::sync::atomic::AtomicU64,
    /// Of the retired pre-existing controllers, those the Adopt path would
    /// have adopted. Only this count proves the reopen avoided the bug.
    pub(super) retired_adoptable_leftovers: std::sync::atomic::AtomicU64,
    /// Intent paths this registry instance published. `retire_identity` uses
    /// it to keep its own failed connects out of the pre-restart count.
    /// Lock order: `admission`, then this set.
    own_intents: Mutex<std::collections::HashSet<PathBuf>>,
    /// Pre-existing intents this process adopted. Clean close retires only
    /// intents that were neither published nor adopted here.
    adopted_intents: Mutex<std::collections::HashSet<PathBuf>>,
    /// Pre-existing intents kept by `enforce_adopt_budget` whose live
    /// controllers are not yet adopted into the pool. Their resources count
    /// against the pool's RDMA budget until adopted or retired.
    kept_adopt_intents: Mutex<std::collections::HashMap<PathBuf, KeptAdoptIntent>>,
    /// Test only: the next fabrics connect write returns ECONNRESET before it
    /// touches the kernel, with its intent already durable.
    #[cfg(test)]
    pub(super) connect_rejected: std::sync::atomic::AtomicU32,
    /// Test only: the next fabrics connect write returns -EALREADY before it
    /// touches the kernel, with its intent already durable.
    #[cfg(test)]
    pub(super) connect_ealready: std::sync::atomic::AtomicU32,
    /// Test only: the next connects fail after writing their durable intent,
    /// exactly as a `create` whose verify finds the new controller stopped
    /// does. The intent is left for reconciliation.
    #[cfg(test)]
    pub(super) after_reserve_lost: std::sync::atomic::AtomicU32,
    /// Test only: connect workers to hold before they create a controller.
    #[cfg(test)]
    pub(super) worker_pauses: Mutex<std::collections::VecDeque<WorkerPause>>,
    /// Test only: clock used by the connect deadline checks.
    #[cfg(test)]
    pub(super) connect_clock: Mutex<Option<Arc<dyn Fn() -> Instant + Send + Sync>>>,
}

#[derive(Clone)]
pub struct LiveConnectionRegistry {
    pub(super) inner: Arc<RegistryInner>,
}

/// One adoption decision made under the admission lock. The controllers are
/// built but not retired inside the lock, so a slow teardown cannot block a
/// concurrent `reserve` or `remove_intent`.
enum AdoptionPlan {
    /// Reuse `controller`; retire every other matching controller. The intent
    /// stays until `disconnect_inner` removes it.
    Adopt {
        controller: Box<LiveController>,
        retire: Vec<LiveController>,
        intent_path: PathBuf,
    },
    /// The intent and every matching controller must go before a fresh connect.
    Declined {
        retire: Vec<LiveController>,
        intent_path: PathBuf,
    },
}

/// A `flock` belongs to the open file description, which a forked child shares
/// until it execs; closing our descriptor would leave the lock held in that
/// window. `LOCK_UN` releases it on the shared description (the same rule
/// `NamespaceGuard::HeldLocks` applies to directory locks).
impl Drop for RegistryInner {
    fn drop(&mut self) {
        let _ = self._lock.unlock();
    }
}

impl LiveConnectionRegistry {
    /// Takes exclusive ownership of a private persistent directory and
    /// reconciles its durable intents before returning: `Retire` deletes every
    /// recorded controller, `Adopt` keeps the one live controller per intent.
    /// Host identities must be unique to this registry; authority open
    /// reconciles here before fencing the targets.
    ///
    /// The mode is a required argument: an admin-only registry must never adopt
    /// a controller it does not own.
    pub(crate) fn open(directory: &Path, mode: RegistryMode) -> io::Result<Self> {
        Self::open_with_keep_alive(
            directory,
            mode,
            crate::distributed::nvmeof::live_connect::KEEP_ALIVE_TMO_SECS,
        )
    }

    /// Opens a registry whose connects request `keep_alive_tmo`, derived from
    /// the configured resume budget.
    pub(crate) fn open_with_keep_alive(
        directory: &Path,
        mode: RegistryMode,
        keep_alive_tmo: u32,
    ) -> io::Result<Self> {
        Self::open_at(
            directory,
            Path::new("/sys/class/nvme"),
            Path::new("/run/udev/queue"),
            mode,
            keep_alive_tmo,
        )
    }

    /// Test only: a second descriptor on the registry lock's open file
    /// description, standing in for the copy a forked child inherits.
    #[cfg(test)]
    pub(super) fn lock_handle_for_test(&self) -> io::Result<File> {
        self.inner._lock.try_clone()
    }

    /// Testable constructor with the controller sysfs root and udev queue
    /// explicitly named. Production passes the kernel paths above.
    pub(super) fn open_at(
        directory: &Path,
        controller_root: &Path,
        udev_queue: &Path,
        mode: RegistryMode,
        keep_alive_tmo: u32,
    ) -> io::Result<Self> {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory)?;
        let meta = std::fs::metadata(directory)?;
        if !meta.is_dir() || meta.mode() & 0o077 != 0 {
            return Err(invalid("connection registry must be private"));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(directory.join("lock"))?;
        // SAFETY: flock operates on the live lock file descriptor.
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } < 0 {
            return Err(io::Error::last_os_error());
        }
        let registry = Self {
            inner: Arc::new(RegistryInner {
                directory: directory.to_owned(),
                controller_root: controller_root.to_owned(),
                udev_queue: udev_queue.to_owned(),
                mode,
                keep_alive_tmo,
                _lock: lock,
                admission: Mutex::new(AdmissionState::default()),
                uncertain: AtomicBool::new(false),
                retired_leftover_controllers: std::sync::atomic::AtomicU64::new(0),
                retired_adoptable_leftovers: std::sync::atomic::AtomicU64::new(0),
                own_intents: Mutex::new(std::collections::HashSet::new()),
                adopted_intents: Mutex::new(std::collections::HashSet::new()),
                kept_adopt_intents: Mutex::new(std::collections::HashMap::new()),
                #[cfg(test)]
                after_reserve_lost: std::sync::atomic::AtomicU32::new(0),
                #[cfg(test)]
                connect_rejected: std::sync::atomic::AtomicU32::new(0),
                #[cfg(test)]
                connect_ealready: std::sync::atomic::AtomicU32::new(0),
                #[cfg(test)]
                worker_pauses: Mutex::new(std::collections::VecDeque::new()),
                #[cfg(test)]
                connect_clock: Mutex::new(None),
            }),
        };
        registry.reconcile()?;
        Ok(registry)
    }

    pub(super) fn adopts(&self) -> bool {
        self.inner.mode == RegistryMode::Adopt
    }

    /// Every durable intent, in stable path order so a multi-intent registry
    /// reconciles deterministically.
    fn intents(&self) -> io::Result<Vec<(PathBuf, Intent)>> {
        let mut intents = Vec::new();
        for entry in std::fs::read_dir(&self.inner.directory)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let intent: Intent = serde_json::from_slice(&std::fs::read(&path)?)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            intents.push((path, intent));
        }
        intents.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        Ok(intents)
    }

    pub(super) fn reconcile(&self) -> io::Result<()> {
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
    fn reconcile_retire_intent(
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
            let live = controller.state == "live";
            let mut owned = self.controller_from_match(
                intent.target.clone(),
                &intent.host_nqn,
                intent.host_id,
                controller,
                intent_path.to_owned(),
            );
            owned.verify()?;
            let adoptable = classify && compatible && live && owned.verify_queue_geometry().is_ok();
            let state = attr(&owned.pinned().join("state"))?;
            if matches!(state.as_str(), "deleting" | "deleting (no IO)" | "dead") {
                owned.deletion = DeletionState::Initiated;
            }
            owned.retire(deadline)?;
            counts.retired += 1;
            if adoptable {
                counts.adoptable += 1;
            }
        }
        self.remove_intent(intent_path)?;
        Ok(counts)
    }

    fn reconcile_retire(&self) -> io::Result<()> {
        let deadline = Instant::now() + CLEANUP_TIMEOUT;
        for (path, intent) in self.intents()? {
            remaining(deadline)?;
            self.reconcile_retire_intent(&path, &intent, deadline, false, false)?;
        }
        Ok(())
    }

    /// Durable intents grouped by controller identity, in first-intent path
    /// order so budget and reconcile decisions stay deterministic.
    fn identity_groups(&self) -> io::Result<Vec<Vec<(PathBuf, Intent)>>> {
        let mut groups: Vec<Vec<(PathBuf, Intent)>> = Vec::new();
        let mut index: std::collections::HashMap<IdentityKey, usize> =
            std::collections::HashMap::new();
        for (path, intent) in self.intents()? {
            let key = (
                intent.target.nqn.clone(),
                intent.host_nqn.clone(),
                intent.host_id,
            );
            if let Some(&position) = index.get(&key) {
                groups[position].push((path, intent));
            } else {
                index.insert(key, groups.len());
                groups.push(vec![(path, intent)]);
            }
        }
        Ok(groups)
    }

    /// Keep up to one live controller per intent of each identity group and
    /// retire every other match. Kept controllers are left untouched and their
    /// intents stay durable.
    fn reconcile_adopt(&self) -> io::Result<()> {
        let deadline = Instant::now() + CLEANUP_TIMEOUT;
        for group in self.identity_groups()? {
            remaining(deadline)?;
            let _ = self.keep_group_matching_controllers(&group, deadline)?;
        }
        Ok(())
    }

    /// Keep at most `capacity` adopted intents and only while their controller
    /// resources fit `budget`. Excess or over-budget intents are retired with
    /// their matching controllers before any new connect can use the pool.
    /// Kept intents are reported through `adopt_reserved_resources` so their
    /// live controllers count against the pool budget before adoption.
    pub(crate) fn enforce_adopt_budget(
        &self,
        budget: Option<crate::distributed::nvmeof::live_pool::ControllerResourceBudget>,
        capacity: usize,
    ) -> io::Result<()> {
        if self.inner.mode != RegistryMode::Adopt {
            return Ok(());
        }
        let deadline = Instant::now() + CLEANUP_TIMEOUT;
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
        let mut kept = std::collections::HashMap::new();
        let mut used = (0u64, 0u64);
        let mut kept_count = 0usize;
        for group in self.identity_groups()? {
            remaining(deadline)?;
            // Intents this process published or adopted are already accounted
            // by the pool's own entries; never retire or double-count them.
            let pre_existing: Vec<(PathBuf, Intent)> = group
                .iter()
                .filter(|(path, _)| !own.contains(path) && !adopted.contains(path))
                .cloned()
                .collect();
            if pre_existing.is_empty() {
                continue;
            }
            let resources = pre_existing
                .iter()
                .fold((0u64, 0u64), |(mr, qp), (_, intent)| {
                    let (add_mr, add_qp) =
                        crate::distributed::nvmeof::live_pool::controller_resources(
                            intent.target.geometry,
                        );
                    (mr.saturating_add(add_mr), qp.saturating_add(add_qp))
                });
            let fits = kept_count.saturating_add(pre_existing.len()) <= capacity
                && budget.is_none_or(|budget| {
                    used.0.saturating_add(resources.0) <= budget.max_mr
                        && used.1.saturating_add(resources.1) <= budget.max_qp
                });
            if !fits {
                let claimed = self.claimed_controller_names()?;
                for (_, intent) in &pre_existing {
                    for candidate in self.matching_controllers(intent)? {
                        if claimed.contains(&candidate.name) {
                            continue;
                        }
                        remaining(deadline)?;
                        let mut controller = self.controller_from_match(
                            intent.target.clone(),
                            &intent.host_nqn,
                            intent.host_id,
                            candidate,
                            PathBuf::new(),
                        );
                        controller.retire(deadline)?;
                    }
                }
                for (path, _) in &pre_existing {
                    self.remove_intent(path)?;
                }
                continue;
            }
            if self.keep_group_matching_controllers(&group, deadline)? {
                kept_count = kept_count.saturating_add(pre_existing.len());
                used = (
                    used.0.saturating_add(resources.0),
                    used.1.saturating_add(resources.1),
                );
                for (path, intent) in pre_existing {
                    let resources = crate::distributed::nvmeof::live_pool::controller_resources(
                        intent.target.geometry,
                    );
                    kept.insert(path, KeptAdoptIntent { intent, resources });
                }
            }
        }
        let mut current = self
            .inner
            .kept_adopt_intents
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        current.clear();
        for (path, entry) in kept {
            // An adoption racing this scan may have taken the intent after it
            // was read; its own forget call removes it once we release the lock.
            if !self.own_intent(&path) && !self.adopted_intent(&path) {
                current.insert(path, entry);
            }
        }
        Ok(())
    }

    /// Resources of pre-existing intents kept for adoption whose controllers
    /// are not yet in the pool.
    pub(crate) fn adopt_reserved_resources(&self) -> io::Result<(u64, u64)> {
        let kept = self
            .inner
            .kept_adopt_intents
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        Ok(kept.values().fold((0u64, 0u64), |(mr, qp), entry| {
            (
                mr.saturating_add(entry.resources.0),
                qp.saturating_add(entry.resources.1),
            )
        }))
    }

    /// Resources of kept pre-existing intents matching one controller identity.
    pub(crate) fn adopt_reserved_for_identity(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> io::Result<(u64, u64)> {
        let kept = self
            .inner
            .kept_adopt_intents
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        Ok(kept
            .values()
            .filter(|entry| {
                entry.intent.target.nqn == target.nqn
                    && entry.intent.host_nqn == host_nqn
                    && entry.intent.host_id == host_id
            })
            .fold((0u64, 0u64), |(mr, qp), entry| {
                (
                    mr.saturating_add(entry.resources.0),
                    qp.saturating_add(entry.resources.1),
                )
            }))
    }

    /// Remove and return the kept reservations matching one identity once the
    /// pool takes ownership of that identity's entry.
    pub(crate) fn take_adopt_reserved_for_identity(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> io::Result<(u64, u64)> {
        let mut kept = self
            .inner
            .kept_adopt_intents
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        let mut taken = (0u64, 0u64);
        kept.retain(|_, entry| {
            let matches = entry.intent.target.nqn == target.nqn
                && entry.intent.host_nqn == host_nqn
                && entry.intent.host_id == host_id;
            if matches {
                taken = (
                    taken.0.saturating_add(entry.resources.0),
                    taken.1.saturating_add(entry.resources.1),
                );
            }
            !matches
        });
        Ok(taken)
    }

    /// Retire every durable intent whose target NQN matches `predicate` and
    /// its matching controllers, regardless of whether this process published
    /// or adopted the intent. Used at open to disconnect previous-epoch
    /// archive controllers that the owner has already removed.
    pub(crate) fn retire_intents_where(&self, predicate: impl Fn(&str) -> bool) -> io::Result<()> {
        let deadline = Instant::now() + CLEANUP_TIMEOUT;
        for (path, intent) in self.intents()? {
            if !predicate(&intent.target.nqn) {
                continue;
            }
            remaining(deadline)?;
            self.reconcile_retire_intent(&path, &intent, deadline, false, false)?;
        }
        Ok(())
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
        let deadline = Instant::now() + CLEANUP_TIMEOUT;
        for (path, intent) in self.intents()? {
            if own.contains(&path) || adopted.contains(&path) {
                continue;
            }
            remaining(deadline)?;
            self.reconcile_retire_intent(&path, &intent, deadline, false, false)?;
        }
        Ok(())
    }

    /// Keep up to `group.len()` live, geometry-verified controllers for one
    /// identity group and retire every other match. Controllers this process
    /// already owns are never retired. When no controller is kept, every
    /// intent of the group is removed.
    fn keep_group_matching_controllers(
        &self,
        group: &[(PathBuf, Intent)],
        deadline: Instant,
    ) -> io::Result<bool> {
        let Some((first_path, first)) = group.first() else {
            return Ok(false);
        };
        let group_size = group.len();
        let matches = self.matching_controllers(first)?;
        let claimed = self.claimed_controller_names()?;
        let claimed_count = matches
            .iter()
            .filter(|candidate| claimed.contains(&candidate.name))
            .count();
        let mut kept_unclaimed = 0usize;
        for candidate in matches {
            remaining(deadline)?;
            if claimed.contains(&candidate.name) {
                continue;
            }
            let live = candidate.state == "live";
            let mut controller = self.controller_from_match(
                first.target.clone(),
                &first.host_nqn,
                first.host_id,
                candidate,
                first_path.clone(),
            );
            if claimed_count + kept_unclaimed < group_size
                && live
                && controller.verify().is_ok()
                && controller.verify_queue_geometry().is_ok()
            {
                kept_unclaimed += 1;
                // Drop without retiring: this is a controller the pool keeps.
                continue;
            }
            controller.retire(deadline)?;
        }
        if claimed_count + kept_unclaimed > 0 {
            Ok(true)
        } else {
            for (path, _) in group {
                self.remove_intent(path)?;
            }
            Ok(false)
        }
    }

    /// Whether this identity has a durable intent for another archive path.
    pub(super) fn identity_has_other_path_intent(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> io::Result<bool> {
        Ok(self
            .identity_intents(target, host_nqn, host_id)?
            .into_iter()
            .any(|(_, intent)| intent.target.path != target.path))
    }

    /// Every intent recorded for one controller identity.
    fn identity_intents(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> io::Result<Vec<(PathBuf, Intent)>> {
        Ok(self
            .intents()?
            .into_iter()
            .filter(|(_, intent)| {
                intent.target.nqn == target.nqn
                    && intent.host_nqn == host_nqn
                    && intent.host_id == host_id
            })
            .collect())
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
        let group = self.identity_intents(target, host_nqn, host_id)?;
        if group.is_empty() {
            return Ok(());
        }
        match self.inner.mode {
            RegistryMode::Retire => {
                for (path, intent) in &group {
                    remaining(deadline)?;
                    self.reconcile_retire_intent(path, intent, deadline, false, false)?;
                }
            }
            RegistryMode::Adopt => {
                let _ = self.keep_group_matching_controllers(&group, deadline)?;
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
    pub(super) fn retire_identity(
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

    /// Whether a recovery may adopt this identity's controller: its durable
    /// intent must record the owner incarnation the caller now sees. A
    /// different or unknown incarnation returns false and takes the fresh path.
    pub(super) fn recovery_may_adopt(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        current: Option<[u8; 16]>,
    ) -> io::Result<bool> {
        let group = self.identity_intents(target, host_nqn, host_id)?;
        if group.is_empty() {
            return Ok(false);
        }
        Ok(group.iter().all(|(_, intent)| {
            matches!(
                (intent.owner_incarnation, current),
                (Some(recorded), Some(current)) if recorded == current
            )
        }))
    }

    /// Whether this registry instance published `path`.
    fn own_intent(&self, path: &Path) -> bool {
        self.inner
            .own_intents
            .lock()
            .is_ok_and(|own| own.contains(path))
    }

    fn remember_own_intent(&self, path: &Path) {
        if let Ok(mut own) = self.inner.own_intents.lock() {
            own.insert(path.to_owned());
        }
    }

    fn forget_own_intent(&self, path: &Path) {
        if let Ok(mut own) = self.inner.own_intents.lock() {
            own.remove(path);
        }
    }

    fn remember_adopted_intent(&self, path: &Path) {
        if let Ok(mut adopted) = self.inner.adopted_intents.lock() {
            adopted.insert(path.to_owned());
        }
    }

    fn forget_adopted_intent(&self, path: &Path) {
        if let Ok(mut adopted) = self.inner.adopted_intents.lock() {
            adopted.remove(path);
        }
    }

    fn adopted_intent(&self, path: &Path) -> bool {
        self.inner
            .adopted_intents
            .lock()
            .is_ok_and(|adopted| adopted.contains(path))
    }

    fn forget_kept_adopt_intent(&self, path: &Path) {
        if let Ok(mut kept) = self.inner.kept_adopt_intents.lock() {
            kept.remove(path);
        }
    }

    /// Record that this process owns the controller `name` for `intent_path`.
    pub(super) fn remember_claimed_controller(&self, intent_path: &Path, name: &str) {
        if let Ok(mut state) = self.inner.admission.lock() {
            state
                .claimed_controllers
                .insert(intent_path.to_owned(), name.to_owned());
        }
    }

    /// Controller sysfs names this process already owns.
    fn claimed_controller_names(&self) -> io::Result<std::collections::HashSet<String>> {
        let state = self
            .inner
            .admission
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        Ok(state.claimed_controllers.values().cloned().collect())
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

    /// Test only: the next fabrics connect write returns ECONNRESET.
    #[cfg(test)]
    pub(crate) fn fail_next_connect_rejected(&self) {
        self.inner.connect_rejected.fetch_add(1, Ordering::Relaxed);
    }

    /// Test only: the next fabrics connect write returns -EALREADY.
    #[cfg(test)]
    pub(crate) fn fail_next_connect_ealready(&self) {
        self.inner.connect_ealready.fetch_add(1, Ordering::Relaxed);
    }

    /// Test only: consume one armed -EALREADY connect rejection.
    #[cfg(test)]
    pub(super) fn take_connect_ealready_for_test(&self) -> bool {
        self.inner
            .connect_ealready
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |armed| {
                armed.checked_sub(1)
            })
            .is_ok()
    }

    /// Test only: consume one armed definitive connect rejection.
    #[cfg(test)]
    pub(super) fn take_connect_rejected_for_test(&self) -> bool {
        self.inner
            .connect_rejected
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |armed| {
                armed.checked_sub(1)
            })
            .is_ok()
    }

    /// Test only: the next connect fails after its durable intent is written,
    /// leaving the intent behind like a `create` verify loss.
    #[cfg(test)]
    pub(crate) fn fail_next_after_reserve_loss(&self) {
        self.inner
            .after_reserve_lost
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Test only: hold the next connect worker before it creates a
    /// controller. Returns the entry signal and the release sender; the
    /// released worker reports a typed worker-uncertain error and never opens
    /// a fabrics device.
    #[cfg(test)]
    pub(crate) fn block_next_connect_worker(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release) = std::sync::mpsc::sync_channel(1);
        self.inner
            .worker_pauses
            .lock()
            .expect("worker pause lock")
            .push_back(WorkerPause { entered, release });
        (entered_rx, release_tx)
    }

    /// Test only: hold a connect worker if a pause is armed.
    #[cfg(test)]
    pub(super) fn pause_worker(&self) -> io::Result<()> {
        let pause = self
            .inner
            .worker_pauses
            .lock()
            .map_err(|_| invalid("worker pause poisoned"))?
            .pop_front();
        let Some(pause) = pause else {
            return Ok(());
        };
        let _ = pause.entered.send(());
        let _ = pause.release.recv();
        Err(worker_uncertain_error(io::ErrorKind::TimedOut))
    }

    /// Test only: replace the clock used by connect deadline checks.
    #[cfg(test)]
    pub(crate) fn set_connect_clock_for_test(&self, clock: Arc<dyn Fn() -> Instant + Send + Sync>) {
        *self.inner.connect_clock.lock().expect("connect clock lock") = Some(clock);
    }

    /// Test only: the injected connect clock, if armed.
    #[cfg(test)]
    pub(super) fn connect_clock_for_test(&self) -> Option<Arc<dyn Fn() -> Instant + Send + Sync>> {
        self.inner
            .connect_clock
            .lock()
            .ok()
            .and_then(|clock| clock.clone())
    }

    /// Test only: one armed after-reserve loss, if any.
    #[cfg(test)]
    pub(super) fn take_after_reserve_loss(&self) -> bool {
        self.inner
            .after_reserve_lost
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |armed| {
                armed.checked_sub(1)
            })
            .is_ok()
    }

    /// Whether a controller with this subsystem and host identity remains in
    /// the kernel. `deleting` and `dead` controllers do not block a connect;
    /// everything else does, including `connecting` and `resetting`.
    fn has_identity_controller(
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
            path: target.path,
        };
        Ok(self
            .matching_controllers(&intent)?
            .into_iter()
            .any(|m| !matches!(m.state.as_str(), "deleting" | "deleting (no IO)" | "dead")))
    }

    /// Number of non-deleting controllers for this subsystem and host identity.
    fn identity_controller_count(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> io::Result<usize> {
        let intent = Intent {
            target: target.clone(),
            host_nqn: host_nqn.to_owned(),
            host_id,
            owner_incarnation: None,
            path: target.path,
        };
        Ok(self
            .matching_controllers(&intent)?
            .into_iter()
            .filter(|m| !matches!(m.state.as_str(), "deleting" | "deleting (no IO)" | "dead"))
            .count())
    }

    /// One bounded reconcile after `-EALREADY`. `Ok(None)` means no controller
    /// for the identity remains and the caller may retry the connect once; the
    /// typed error is the operator-visible fail-stop when one remains. The
    /// reconcile never runs past the caller's acquisition deadline.
    pub(super) fn already_connected_outcome(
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
    fn matching_controllers(&self, intent: &Intent) -> io::Result<Vec<ControllerMatch>> {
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
            if !name
                .strip_prefix("nvme")
                .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
            {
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

    fn controller_from_match(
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
                namespace_watch: None,
                #[cfg(test)]
                test_binding_file: None,
                keep_alive_tmo: self.inner.keep_alive_tmo,
            }),
            instance: m.instance,
            deletion,
            registry: self.clone(),
            intent_path,
            teardown_locks: Vec::new(),
            #[cfg(test)]
            disconnect_hook: None,
            #[cfg(test)]
            keep_alive_hook: Some(Arc::new(|_, _| {})),
            #[cfg(test)]
            after_keep_alive_hook: None,
        }
    }

    /// Under the admission lock, find the durable intent for this identity and
    /// decide whether its live controller may be adopted. The caller resolves
    /// the namespace after this returns; a resolve failure retires the
    /// controller and removes the intent before a fresh connect.
    pub(super) fn try_adopt_controller(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        deadline: Instant,
    ) -> io::Result<Option<LiveController>> {
        let plan = {
            let guard = self
                .inner
                .admission
                .lock()
                .map_err(|_| invalid("registry lock poisoned"))?;
            if self.inner.uncertain.load(Ordering::Acquire) {
                return Err(invalid("registry durability is uncertain"));
            }
            remaining(deadline)?;
            let group = self.identity_intents(target, host_nqn, host_id)?;
            let Some((intent_path, intent)) = group
                .iter()
                .find(|(_, intent)| intent.target.path == target.path)
                .cloned()
            else {
                return Ok(None);
            };
            // The intent's controller-defining configuration must match the
            // caller before anything is built for a namespace. A geometry change
            // is operator configuration, not part of the authority manifest, so
            // an adopted controller would otherwise keep the old queue set.
            let compatible = intent.target.nqn == target.nqn
                && intent.target.address == target.address
                && intent.target.service == target.service
                && intent.target.transport == target.transport
                && intent.target.geometry == target.geometry;
            let claimed: std::collections::HashSet<String> =
                guard.claimed_controllers.values().cloned().collect();
            let matches = self.matching_controllers(&intent)?;
            if !compatible {
                let retire = matches
                    .into_iter()
                    .filter(|m| !claimed.contains(&m.name))
                    .map(|m| {
                        self.controller_from_match(
                            intent.target.clone(),
                            &intent.host_nqn,
                            intent.host_id,
                            m,
                            intent_path.clone(),
                        )
                    })
                    .collect();
                AdoptionPlan::Declined {
                    retire,
                    intent_path,
                }
            } else {
                let group_size = group.len();
                let claimed_count = matches.iter().filter(|m| claimed.contains(&m.name)).count();
                let mut controllers = matches
                    .into_iter()
                    .filter(|m| !claimed.contains(&m.name))
                    .map(|m| {
                        let live = m.state == "live";
                        (
                            self.controller_from_match(
                                intent.target.clone(),
                                &intent.host_nqn,
                                intent.host_id,
                                m,
                                intent_path.clone(),
                            ),
                            live,
                        )
                    })
                    .collect::<Vec<_>>();
                let kept = controllers.iter().position(|(controller, live)| {
                    *live
                        && controller.verify().is_ok()
                        && controller.verify_queue_geometry().is_ok()
                });
                match kept {
                    Some(index) => {
                        let (mut controller, _) = controllers.swap_remove(index);
                        let keep_remaining = group_size.saturating_sub(claimed_count + 1);
                        let mut kept_remaining = 0usize;
                        let mut retire = Vec::new();
                        for (candidate, live) in controllers {
                            if kept_remaining < keep_remaining
                                && live
                                && candidate.verify().is_ok()
                                && candidate.verify_queue_geometry().is_ok()
                            {
                                kept_remaining += 1;
                            } else {
                                retire.push(candidate);
                            }
                        }
                        // The controller was verified against the intent's
                        // member. The caller resolves a different namespace
                        // of the same subsystem, and compatibility already
                        // proved every controller-defining field equal.
                        let resolver = Arc::get_mut(&mut controller.resolver)
                            .ok_or_else(|| invalid("adopted controller resolver is shared"))?;
                        resolver.target = target.clone();
                        AdoptionPlan::Adopt {
                            controller: Box::new(controller),
                            retire,
                            intent_path,
                        }
                    }
                    None => AdoptionPlan::Declined {
                        retire: controllers.into_iter().map(|(c, _)| c).collect(),
                        intent_path,
                    },
                }
            }
        };
        match plan {
            AdoptionPlan::Adopt {
                controller,
                retire,
                intent_path,
            } => {
                // Retire duplicate matches before any I/O on the adopted
                // controller, so the one-controller invariant holds.
                for mut controller in retire {
                    controller.retire(deadline)?;
                }
                self.remember_adopted_intent(&intent_path);
                self.remember_claimed_controller(&intent_path, &controller.resolver.name);
                self.forget_kept_adopt_intent(&intent_path);
                Ok(Some(*controller))
            }
            AdoptionPlan::Declined {
                retire,
                intent_path,
            } => {
                for mut controller in retire {
                    controller.retire(deadline)?;
                }
                self.remove_intent(&intent_path)?;
                Ok(None)
            }
        }
    }

    pub(super) fn remove_intent(&self, path: &Path) -> io::Result<()> {
        let mut state = self
            .inner
            .admission
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        self.remove_intent_locked(path, &mut state)
    }

    fn remove_intent_locked(&self, path: &Path, state: &mut AdmissionState) -> io::Result<()> {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        self.forget_own_intent(path);
        self.forget_adopted_intent(path);
        self.forget_kept_adopt_intent(path);
        state.claimed_controllers.remove(path);
        if let Err(error) = File::open(&self.inner.directory).and_then(|dir| dir.sync_all()) {
            self.inner.uncertain.store(true, Ordering::Release);
            return Err(error);
        }
        Ok(())
    }

    /// A fabrics connect write failed definitively: when sysfs proves no
    /// controller exists for this subsystem and host identity, resolve the
    /// durable intent to absent so the pool clears its entry and the caller
    /// may retry. Any matching controller, unreadable sysfs or a registry
    /// problem is ambiguous: the intent stays quarantined.
    pub(super) fn resolve_definitive_connect_failure(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> io::Result<bool> {
        let mut state = self
            .inner
            .admission
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        if self.inner.uncertain.load(Ordering::Acquire) {
            return Err(invalid("registry durability is uncertain"));
        }
        let group = self.identity_intents(target, host_nqn, host_id)?;
        if group.is_empty() {
            return Ok(true);
        }
        if self.identity_controller_count(target, host_nqn, host_id)? >= group.len() {
            return Ok(false);
        }
        for (path, intent) in group {
            if intent.target.path == target.path {
                self.remove_intent_locked(&path, &mut state)?;
            }
        }
        Ok(true)
    }

    /// Remove the durable intent of one path of an identity.
    pub(super) fn remove_intent_for_path(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> io::Result<()> {
        let mut state = self
            .inner
            .admission
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        for (path, intent) in self.identity_intents(target, host_nqn, host_id)? {
            if intent.target.path == target.path {
                self.remove_intent_locked(&path, &mut state)?;
            }
        }
        Ok(())
    }
    pub(super) fn reserve(&self, intent: &Intent) -> io::Result<PathBuf> {
        let _guard = self
            .inner
            .admission
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        if self.inner.uncertain.load(Ordering::Acquire) {
            return Err(invalid("registry durability is uncertain"));
        }
        for entry in std::fs::read_dir(&self.inner.directory)? {
            let entry = entry?;
            if entry.path().extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let previous: Intent = serde_json::from_slice(&std::fs::read(entry.path())?)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if previous.target.nqn == intent.target.nqn
                && previous.host_nqn == intent.host_nqn
                && previous.target.path == intent.target.path
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "connection intent remains active or quarantined",
                ));
            }
        }
        let path = self.write_intent(intent)?;
        self.remember_own_intent(&path);
        Ok(path)
    }

    /// Publish one complete intent atomically. Recovery ignores abandoned
    /// temporary files.
    fn write_intent(&self, intent: &Intent) -> io::Result<PathBuf> {
        let mut nonce = [0u8; 16];
        File::open("/dev/urandom")?.read_exact(&mut nonce)?;
        let nonce = uuid_string(nonce);
        let path = self.inner.directory.join(format!("{nonce}.json"));
        let temporary = self.inner.directory.join(format!("{nonce}.tmp"));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        serde_json::to_writer(&mut file, intent).map_err(io::Error::other)?;
        file.sync_all()?;
        std::fs::hard_link(&temporary, &path)?;
        std::fs::remove_file(&temporary)?;
        File::open(&self.inner.directory)?.sync_all()?;
        Ok(path)
    }

    /// Test only: publish an intent as if a previous process had left it.
    #[cfg(test)]
    pub(super) fn seed_intent(&self, intent: &Intent) -> io::Result<PathBuf> {
        self.write_intent(intent)
    }
    pub(crate) fn has_intent(&self, nqn: &str, host_nqn: &str, path: u32) -> io::Result<bool> {
        let _guard = self
            .inner
            .admission
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        if self.inner.uncertain.load(Ordering::Acquire) {
            return Err(invalid("registry durability is uncertain"));
        }
        for entry in std::fs::read_dir(&self.inner.directory)? {
            let entry = entry?;
            if entry.path().extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let intent: Intent = serde_json::from_slice(&std::fs::read(entry.path())?)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if intent.target.nqn == nqn && intent.host_nqn == host_nqn && intent.target.path == path
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
    /// The keep-alive every connect through this registry requests.
    pub(crate) fn keep_alive_tmo(&self) -> u32 {
        self.inner.keep_alive_tmo
    }

    #[cfg(test)]
    pub(crate) fn connect(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        adoption: ControllerAdoption,
        deadline: Instant,
    ) -> io::Result<(LiveController, LiveNamespaceBinding)> {
        self.connect_with_paths(target, host_nqn, host_id, access, adoption, 1, deadline)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn connect_with_paths(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        adoption: ControllerAdoption,
        expected_paths: u32,
        deadline: Instant,
    ) -> io::Result<(LiveController, LiveNamespaceBinding)> {
        LiveController::connect(
            self,
            target,
            host_nqn,
            host_id,
            access,
            adoption,
            expected_paths,
            deadline,
        )
    }
    /// Connect and verify the controller alone, for admin-only users such as
    /// the commissioning write-protect path.
    pub(crate) fn connect_controller(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<LiveController> {
        LiveController::connect_controller(
            self,
            target,
            host_nqn,
            host_id,
            owner_incarnation,
            deadline,
        )
    }
}
