use super::*;

/// Short best-effort cap for teardown's namespace settle, never a namespace
/// open gate. The scan runs on the driver's own workqueue after the fabrics
/// connect returns, so the disk can appear after the caller already asked to
/// remove the controller. A namespace that never appears is not an error: the
/// removal then leaves nothing to scan.
const NAMESPACE_SETTLE_CAP: Duration = Duration::from_secs(2);

/// Minimum keep-alive timeout requested before a controller delete.
const DELETE_KEEP_ALIVE_MIN_SECS: u32 = 60;

/// Maximum keep-alive timeout requested before a controller delete.
const DELETE_KEEP_ALIVE_MAX_SECS: u32 = 255;

/// Maximum delete deadline when the namespace count is unknown.
pub(in crate::distributed::nvmeof) const DELETE_MAX_DEADLINE_SECS: u64 = 255;

/// What the kernel takes to remove one namespace of a controller, rounded up
/// (13 s for 221 namespaces).
const DELETE_NAMESPACE_COST_MS: u64 = 60;

/// Extra time beyond the expected namespace removal for the delete deadline.
const DELETE_DEADLINE_MARGIN_MS: u64 = 10_000;

/// The keep-alive timeout to request before deleting a controller with
/// `namespaces` exported namespaces. nvmet can expire the controller as early
/// as 0.5 x kato after the host stops keep-alives, so kato must be at least
/// 2 x the expected removal time; 1.5x headroom gives `3 x teardown`. The
/// value is clamped to 60..=255 s.
///
/// Crash case: if the coordinator dies after this Set Features and the host
/// kernel also dies, the stale target controller can linger for up to
/// `2 x kato` (120 s at 221 namespaces, 370 s at 1024) and holds its QPs/MRs
/// and namespaces until expiry or cleanup. Empty and lost controllers skip
/// the raise.
pub(in crate::distributed::nvmeof) fn delete_keep_alive_tmo(namespaces: u32) -> u32 {
    let teardown_ms = u64::from(namespaces).saturating_mul(DELETE_NAMESPACE_COST_MS);
    let needed_ms = teardown_ms.saturating_mul(3);
    let secs = needed_ms.div_ceil(1_000);
    u32::try_from(secs)
        .unwrap_or(u32::MAX)
        .clamp(DELETE_KEEP_ALIVE_MIN_SECS, DELETE_KEEP_ALIVE_MAX_SECS)
}

/// The keep-alive to request for a delete, or `None` when the raise is
/// skipped. Lost and empty controllers skip the raise; a failed namespace
/// count uses the maximum KATO.
pub(super) fn delete_keep_alive_for(namespaces: Option<u32>, lost: bool) -> Option<u32> {
    if lost {
        return None;
    }
    match namespaces {
        Some(0) => None,
        Some(count) => Some(delete_keep_alive_tmo(count)),
        None => Some(DELETE_KEEP_ALIVE_MAX_SECS),
    }
}

/// The delete deadline for a live controller with exported namespaces. Lost
/// and empty controllers keep the caller's deadline; a failed namespace count
/// uses the maximum deadline.
pub(super) fn delete_deadline_for(
    deadline: Instant,
    now: Instant,
    namespaces: Option<u32>,
    lost: bool,
) -> Instant {
    if lost {
        return deadline;
    }
    let Some(namespaces) = namespaces else {
        return deadline.max(now + Duration::from_secs(DELETE_MAX_DEADLINE_SECS));
    };
    if namespaces == 0 {
        return deadline;
    }
    let teardown_ms = u64::from(namespaces).saturating_mul(DELETE_NAMESPACE_COST_MS);
    let expected_ms = teardown_ms.saturating_mul(3).div_ceil(2);
    let needed = Duration::from_millis(expected_ms.saturating_add(DELETE_DEADLINE_MARGIN_MS));
    deadline.max(now + needed)
}

/// Runs `run` on every item, on at most `threads` threads called `name`, the
/// calling one included, and returns the results in the order they finished.
/// Every thread has ended on return. The caller takes part, so every item runs
/// even if no thread can be spawned.
pub(in crate::distributed::nvmeof) fn run_side_by_side<T: Send, R: Send>(
    name: &str,
    threads: usize,
    items: Vec<T>,
    run: impl Fn(T) -> R + Sync,
) -> Vec<R> {
    let workers = items.len().min(threads);
    let results = Mutex::new(Vec::with_capacity(items.len()));
    let queue = Mutex::new(items.into_iter());
    let work = || {
        loop {
            // A `let` statement: the queue is unlocked while `run` works.
            let item = queue.lock().unwrap_or_else(PoisonError::into_inner).next();
            let Some(item) = item else {
                break;
            };
            let result = run(item);
            results
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(result);
        }
    };
    std::thread::scope(|scope| {
        for _ in 1..workers {
            let spawned = std::thread::Builder::new()
                .name(name.into())
                .spawn_scoped(scope, work);
            if spawned.is_err() {
                break;
            }
        }
        work();
    });
    results.into_inner().unwrap_or_else(PoisonError::into_inner)
}

impl LiveController {
    /// The caller must first close and drain all namespace users. A live
    /// controller with exported namespaces raises KATO and extends the delete
    /// deadline; a lost or empty controller keeps the caller's deadline.
    pub fn disconnect(&mut self, deadline: Instant) -> io::Result<()> {
        remaining(deadline)?;
        self.disconnect_inner(deadline)
    }

    /// Whether this teardown will need the batch's udev settle. A controller
    /// already retired or already holding teardown locks skips the pre-delete
    /// wait in `retire`.
    pub(in crate::distributed::nvmeof) fn needs_udev_settle(&self) -> bool {
        self.deletion == DeletionState::NotStarted && self.teardown_locks.is_empty()
    }

    /// Wait once for the shared udev queue before a batch of controller
    /// deletes. The per-controller delete waits in `retire` are skipped by
    /// `disconnect_after_udev_settle`.
    pub(in crate::distributed::nvmeof) fn settle_udev(&self, deadline: Instant) -> io::Result<()> {
        wait_for_udev_idle_at(&self.resolver.udev_queue, deadline)
    }

    /// Disconnect after the caller settled the shared udev queue for the
    /// batch, so one controller's event backlog cannot consume another
    /// controller's deadline.
    pub(in crate::distributed::nvmeof) fn disconnect_after_udev_settle(
        &mut self,
        deadline: Instant,
    ) -> io::Result<()> {
        remaining(deadline)?;
        if let Some(outcome) = self.hooks.disconnect(deadline) {
            return outcome;
        }
        self.retire_with_udev_settle(deadline, true)?;
        self.registry.remove_intent(&self.intent_path)
    }

    /// Counts the visible namespace disks of this controller for sizing the
    /// delete keep-alive and deadline. A vanished controller has none left.
    pub(super) fn namespace_count_for_delete(&self) -> io::Result<u32> {
        let controller = self.resolver.controller_root.join(&self.resolver.name);
        if original_removed(&controller, self.resolver.device, self.resolver.inode)? {
            return Ok(0);
        }
        let ctrl = match std::fs::canonicalize(self.pinned()) {
            Ok(path) => path,
            Err(error) if vanished(&error) => return Ok(0),
            Err(error) => {
                return Err(with_context("resolve owned controller", &controller, error));
            }
        };
        let mut nsids = std::collections::BTreeSet::new();
        for disk in owned_visible_disks(
            &self.resolver.block_root,
            &ctrl,
            &self.resolver.name,
            |_| true,
        )? {
            if let Some(nsid) = scan_attribute(&disk.sysfs.join("nsid"))?
                && let Ok(nsid) = nsid.parse::<u32>()
            {
                nsids.insert(nsid);
            }
        }
        Ok(u32::try_from(nsids.len()).unwrap_or(u32::MAX))
    }

    /// Raises the target keep-alive before a delete so nvmet does not expire
    /// the controller while the host removes its namespaces. A lost controller
    /// and an empty controller skip the raise; a failed namespace count uses
    /// the maximum KATO. A failed command is logged by the caller and the
    /// delete proceeds as before.
    fn raise_keep_alive_for_delete(
        &self,
        deadline: Instant,
        namespaces: Option<u32>,
    ) -> io::Result<()> {
        let Some(keep_alive) = delete_keep_alive_for(namespaces, self.resolver.lost()) else {
            return Ok(());
        };
        if self.hooks.raise_keep_alive(deadline, keep_alive) {
            return Ok(());
        }
        let (file, controller_path) = self.open_admin_device_now()?;
        set_keep_alive_timer(&file, &controller_path, keep_alive, deadline)
    }

    fn delete_owned(&mut self, deadline: Instant, namespaces: Option<u32>) -> io::Result<()> {
        let controller_path = self.resolver.controller_root.join(&self.resolver.name);
        let delete_path = self.pinned().join("delete_controller");
        let mut state = self.deletion;
        let result = retire_controller_with_before_delete(
            &mut state,
            &controller_path,
            PinnedIdentity {
                device: self.resolver.device,
                inode: self.resolver.inode,
            },
            deadline,
            || self.verify(),
            || {
                if let Err(error) = self.raise_keep_alive_for_delete(deadline, namespaces) {
                    let keep_alive = delete_keep_alive_for(namespaces, self.resolver.lost())
                        .unwrap_or(DELETE_KEEP_ALIVE_MAX_SECS);
                    eprintln!(
                        "live controller {}: Set Features KATO {keep_alive}s before delete failed; proceeding: {error}",
                        self.resolver.name
                    );
                }
                self.hooks.after_keep_alive();
                Ok(())
            },
            || {
                std::fs::write(&delete_path, b"1").map_err(|error| {
                    // Preserve ENODEV until retirement classifies the teardown race.
                    if vanished(&error) {
                        error
                    } else {
                        with_context("delete owned controller", &delete_path, error)
                    }
                })
            },
        );
        self.deletion = state;
        result
    }

    /// Waits, within a short bound, for the expected namespace disk to appear
    /// before the controller is removed. The removal must not run before the
    /// kernel's deferred namespace scan has created the disk, or the scan's
    /// partition reads can find the last path gone.
    pub(in crate::distributed::nvmeof) fn settle_namespace(
        &mut self,
        deadline: Instant,
    ) -> io::Result<()> {
        let cap = deadline.min(Instant::now() + NAMESPACE_SETTLE_CAP);
        let nsid = self.resolver.target.nsid.to_string();
        loop {
            let pinned = self.pinned();
            let ctrl = match std::fs::canonicalize(&pinned) {
                Ok(ctrl) => ctrl,
                Err(error) if vanished(&error) => return Ok(()),
                Err(error) => {
                    return Err(with_context("resolve owned controller", &pinned, error));
                }
            };
            for disk in owned_visible_disks(
                &self.resolver.block_root,
                &ctrl,
                &self.resolver.name,
                |_| true,
            )? {
                if scan_attribute(&disk.sysfs.join("nsid"))?.as_deref() == Some(nsid.as_str()) {
                    return Ok(());
                }
            }
            if self.resolver.lost() {
                return Ok(());
            }
            let now = Instant::now();
            if now >= cap {
                return Ok(());
            }
            std::thread::sleep((cap - now).min(Duration::from_millis(20)));
        }
    }

    /// Locks the namespace disks (see `lock_controller_disks`) before issuing
    /// the delete, and releases them once the controller is gone.
    pub(super) fn retire(&mut self, deadline: Instant) -> io::Result<()> {
        self.retire_with_udev_settle(deadline, false)
    }

    /// With `udev_settled` the caller already waited for the udev queue.
    pub(super) fn retire_with_udev_settle(
        &mut self,
        deadline: Instant,
        udev_settled: bool,
    ) -> io::Result<()> {
        let resolver = self.resolver.clone();
        let lost = self.resolver.lost();
        let namespaces = if self.deletion == DeletionState::Gone || lost {
            Some(0)
        } else {
            match self.namespace_count_for_delete() {
                Ok(count) => Some(count),
                Err(error) => {
                    eprintln!(
                        "live controller {}: namespace count for delete deadline failed: {error}",
                        self.resolver.name
                    );
                    None
                }
            }
        };
        let deadline = delete_deadline_for(deadline, Instant::now(), namespaces, lost);
        let mut locks = std::mem::take(&mut self.teardown_locks);
        let result = retire_locked(
            &mut locks,
            self.deletion == DeletionState::NotStarted,
            || {
                // A namespace change can leave a probe reading block 0 after
                // the admin command returned. Let udev finish before locking;
                // a batch shutdown settles the shared queue once before any
                // worker starts.
                if !udev_settled {
                    wait_for_udev_idle_at(&resolver.udev_queue, deadline)?;
                }
                resolver.lock_owned_disks(deadline)
            },
            || self.delete_owned(deadline, namespaces),
        );
        self.teardown_locks = locks;
        result
    }

    pub(super) fn disconnect_inner(&mut self, deadline: Instant) -> io::Result<()> {
        self.retire_with_udev_settle(deadline, false)?;
        self.registry.remove_intent(&self.intent_path)
    }
}
