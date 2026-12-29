//! Retiring the controllers of dead files and of broken data paths.
use super::*;

impl LiveControllerPool {
    /// Close the cached handles of retired members, each named by its subsystem
    /// NQN and namespace ID. Their controller serves the other files of the
    /// subsystem and stays, so nothing else closes them before it is dropped.
    /// A handle a reader still holds closes with that reader.
    pub(crate) fn forget_members(&self, members: impl Iterator<Item = (String, u32)>) {
        // Dropped after the locks: the last handle closes its device.
        let mut closed = Vec::new();
        if let Ok(state) = self.state.lock() {
            for (nqn, nsid) in members {
                if let Some(Entry::Ready { lease, .. }) = state.entries.get(&nqn)
                    && let Ok(mut namespaces) = lease.namespaces.lock()
                {
                    closed.extend(
                        [false, true]
                            .into_iter()
                            .filter_map(|write| namespaces.remove(&(nsid, write))),
                    );
                }
            }
        }
        drop(closed);
    }

    /// Disconnect only controllers for the exact retirement files. Busy/pending
    /// entries refuse immediately; unrelated controllers stay cached.
    pub(crate) fn evict_files(
        &self,
        partition: u32,
        epoch: u64,
        bytes: u64,
        files: &[u64],
        deadline: Instant,
    ) -> io::Result<RetirementResult> {
        if bytes == 0 {
            return Err(invalid("live file size is zero"));
        }
        // A controller serves every namespace of its subsystem, so a victim
        // file matches the controller of its subsystem. Busy controllers defer.
        let subsystems: Vec<u64> = files
            .iter()
            .map(|start| start / bytes / FILES_PER_SUBSYSTEM)
            .collect();
        let matches = |identity: &Identity| {
            identity.file.is_some_and(|(owner, source, subsystem)| {
                owner == partition && source == epoch && subsystems.contains(&subsystem)
            })
        };
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        loop {
            if Instant::now() >= deadline {
                return Err(timeout());
            }
            // Check all matching users before disconnecting any idle sibling.
            if state.entries.values().any(|entry| match entry {
                Entry::Pending(identity) | Entry::Closing { identity, .. } => matches(identity),
                Entry::Ready {
                    identity, lease, ..
                } => matches(identity) && !idle(lease),
                Entry::Quarantined { .. } => false,
            }) {
                return Ok(RetirementResult::Busy);
            }
            let Some(key) = state.entries.iter().find_map(|(key, entry)| match entry {
                Entry::Ready { identity, .. } if matches(identity) => Some(key.clone()),
                _ => None,
            }) else {
                return Ok(RetirementResult::Completed);
            };
            let controller = Self::begin_close(&mut state, &key)?;
            let (next, result) =
                self.finish_close(state, &key, controller, |c| c.disconnect(deadline))?;
            state = next;
            result?;
        }
    }

    /// Evict the cached controller of one subsystem after its data path broke.
    ///
    /// Retires the entry only when its lease is verifiably not live: a healthy
    /// replacement another lane cached is left alone. `deadline` is the
    /// teardown's own bound (the callers pass `connect_timeout_ms`), never a
    /// nearly spent operation budget. A delete that does not confirm removal
    /// while the lease is still verifiably not live drops the entry anyway: the
    /// durable intent stays in the registry and the next connect reconciles it,
    /// so a slow teardown never quarantines the subsystem.
    pub(crate) fn evict_lost(&self, nqn: &str, deadline: Instant) -> io::Result<()> {
        let key = nqn.to_owned();
        let lease = {
            let state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            match state.entries.get(&key) {
                // Nothing cached: the next acquisition connects its controller.
                None => return Ok(()),
                // A pending connect owns its entry, a closing one is already
                // being retired, and a quarantined outcome has no controller.
                Some(Entry::Pending(_) | Entry::Closing { .. } | Entry::Quarantined { .. }) => {
                    return Ok(());
                }
                Some(Entry::Ready { lease, .. }) => lease.clone(),
            }
        };
        // The probe reads sysfs, so it runs with no pool lock held.
        if !lease.controller_lost() {
            return Ok(());
        }
        let controller = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            match state.entries.get(&key) {
                Some(Entry::Ready { lease: current, .. }) if Arc::ptr_eq(current, &lease) => {}
                // Another lane retired or replaced it between the probe and now.
                _ => return Ok(()),
            }
            Self::begin_close(&mut state, &key)?
        };
        let mut controller = controller;
        let result = controller.disconnect(deadline);
        let remaining_lost = result.is_err() && lease.controller_lost();
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        if result.is_ok() || remaining_lost {
            state.entries.remove(&key);
        } else if let Some(Entry::Closing { identity, lease }) = state.entries.remove(&key) {
            // The lease is live again, so the delete failed for another reason:
            // keep the controller for reconciliation, unusable until then.
            state.entries.insert(
                key.clone(),
                Entry::Ready {
                    identity,
                    lease,
                    controller,
                    usable: false,
                    last_used: 0,
                },
            );
        }
        self.notify_changed();
        drop(state);
        if result.is_ok() || remaining_lost {
            Ok(())
        } else {
            result
        }
    }

    /// Retire exactly the lease a failed page read used, without a second
    /// liveness probe.
    ///
    /// The retry must not reuse that lease. A generic `evict_lost` vetoes the
    /// eviction when its probe reads live again, after which the pool returns
    /// the failed lease as `Reused`. A different cached lease is left in
    /// place; an entry that is absent, pending or closing cannot be reused by
    /// this retry and is left for its owner.
    pub(crate) fn evict_lease(
        &self,
        failed: &Arc<LiveControllerLease>,
        deadline: Instant,
    ) -> io::Result<()> {
        let key = failed.binding().nqn.clone();
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        match state.entries.get(&key) {
            Some(Entry::Ready { lease, .. }) if Arc::ptr_eq(lease, failed) => {}
            // Not cached under this key: the retry cannot reuse it. A
            // pending or closing entry belongs to a lane that will decide.
            _ => return Ok(()),
        }
        let controller = Self::begin_close(&mut state, &key)?;
        let (state, result) =
            self.finish_close(state, &key, controller, |c| c.disconnect(deadline))?;
        drop(state);
        result
    }

    /// Retire every durable intent whose target NQN matches `predicate` and
    /// its matching controllers, regardless of ownership. The coordinator
    /// calls this at open before any new archive controller connects, so
    /// previous-epoch archive controllers stop counting against the budget
    /// and are never reused.
    pub(crate) fn retire_intents_where(&self, predicate: impl Fn(&str) -> bool) -> io::Result<()> {
        self.registry.retire_intents_where(predicate)
    }

    /// Controllers a fresh recovery acquisition retired from intents that
    /// predate this registry process.
    pub(crate) fn retired_leftover_controllers(&self) -> u64 {
        self.registry.retired_leftover_controllers()
    }

    /// Of those retired pre-existing controllers, how many the Adopt path
    /// would have adopted.
    pub(crate) fn retired_adoptable_leftovers(&self) -> u64 {
        self.registry.retired_adoptable_leftovers()
    }

    /// Whether the subsystem's cached controller is verifiably not live. Reads
    /// sysfs, so a caller runs it only after an acquisition failed.
    pub(crate) fn entry_lost(&self, nqn: &str) -> bool {
        let lease = {
            let Ok(state) = self.state.lock() else {
                return false;
            };
            match state.entries.get(nqn) {
                Some(Entry::Ready { lease, .. }) => lease.clone(),
                _ => return false,
            }
        };
        lease.controller_lost()
    }

    /// The lease a subsystem currently caches, if it is `Ready`. A test reads
    /// it before and after a data break to prove the resume evicted the lost
    /// controller instead of reopening on it; archive retirement reads it to
    /// disconnect an empty shard's controller before deleting the shard.
    pub(crate) fn cached_lease(&self, nqn: &str) -> Option<Arc<LiveControllerLease>> {
        match self.state.lock().ok()?.entries.get(nqn) {
            Some(Entry::Ready { lease, .. }) => Some(lease.clone()),
            _ => None,
        }
    }

    /// Marks an idle `Ready` entry `Closing` and takes its controller, so the
    /// delete can run without the pool lock. Caller must hold the lock.
    pub(super) fn begin_close(state: &mut State, key: &PoolKey) -> io::Result<LiveController> {
        match state.entries.remove(key) {
            Some(Entry::Ready {
                identity,
                lease,
                controller,
                ..
            }) => {
                lease
                    .namespaces
                    .lock()
                    .map_err(|_| invalid("namespace map poisoned"))?
                    .clear();
                state
                    .entries
                    .insert(key.clone(), Entry::Closing { identity, lease });
                Ok(controller)
            }
            Some(other) => {
                state.entries.insert(key.clone(), other);
                Err(invalid("controller pool accounting changed"))
            }
            None => Err(invalid("controller pool accounting changed")),
        }
    }

    /// Runs `delete` with the pool lock released, then relocks. Success removes
    /// the `Closing` entry. Failure restores it as an unusable `Ready` entry that
    /// keeps its controller and durable intent for retry or reconciliation: the
    /// delete may have taken effect before the error. Waiters are woken either way.
    pub(super) fn finish_close<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
        key: &PoolKey,
        mut controller: LiveController,
        delete: impl FnOnce(&mut LiveController) -> io::Result<()>,
    ) -> io::Result<(MutexGuard<'a, State>, io::Result<()>)> {
        drop(state);
        let result = delete(&mut controller);
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        if result.is_ok() {
            state.entries.remove(key);
        } else if let Some(Entry::Closing { identity, lease }) = state.entries.remove(key) {
            state.entries.insert(
                key.to_owned(),
                Entry::Ready {
                    identity,
                    lease,
                    controller,
                    usable: false,
                    last_used: 0,
                },
            );
        }
        self.notify_changed();
        Ok((state, result))
    }
}
