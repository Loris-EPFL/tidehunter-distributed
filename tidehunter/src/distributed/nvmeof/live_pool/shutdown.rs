//! Disconnecting every controller when the pool goes away.
use super::*;

impl Drop for LiveControllerPool {
    fn drop(&mut self) {
        // Pool destruction is blocking, like explicit shutdown. Do not release
        // a pin after an uncertain delete.
        if let Err(error) = self.shutdown_each(Duration::from_secs(30)) {
            eprintln!("live controller pool cleanup failed; pins retained until fence: {error}");
        }
        let Ok(state) = self.state.get_mut() else {
            std::process::abort()
        };
        // A dropped pool must never release its registry lock while a tracked
        // namespace can still have kernel I/O or an external lease can open it.
        if state.entries.values().any(|entry| match entry {
            Entry::Pending(_) => true,
            // Nothing can open I/O on a controller whose delete was started.
            Entry::Quarantined { .. } | Entry::Closing { .. } => false,
            Entry::Ready { lease, .. } => !idle(lease),
        }) {
            std::process::abort();
        }
    }
}

impl LiveControllerPool {
    /// Disconnects every tracked controller, with `per_controller` for each.
    /// All accepted I/O must be drained, all namespace descriptors dropped and
    /// every externally held lease released before. Failed disconnects retain
    /// their entry and durable intent for retry or startup reconciliation.
    /// Idle controllers are disconnected in a bounded parallel batch: one
    /// udev settle covers the batch and each controller gets its own deadline
    /// when its worker starts its delete. The per-controller bound scales with
    /// the namespace count (about 102 s at 1024 namespaces), and the overall
    /// settle deadline is at least the maximum delete deadline (255 s). A
    /// failed delete keeps its entry and durable intent for retry or startup
    /// reconciliation.
    pub fn shutdown_each(&self, per_controller: Duration) -> io::Result<()> {
        let count = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?
            .entries
            .len();
        let count = u32::try_from(count.max(1)).unwrap_or(u32::MAX);
        let overall = per_controller
            .saturating_mul(count)
            .max(Duration::from_secs(DELETE_MAX_DEADLINE_SECS));
        self.shutdown_with(Instant::now() + overall, Some(per_controller), false)
    }

    /// Tear down every healthy idle controller while leaving busy, pending,
    /// quarantined, or closing entries intact. Used when one writer drain
    /// failed during shutdown: the failed client's controller keeps its
    /// intent for recovery, while unrelated healthy controllers are deleted.
    pub(crate) fn shutdown_idle_each(&self, per_controller: Duration) -> io::Result<()> {
        let count = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?
            .entries
            .len();
        let count = u32::try_from(count.max(1)).unwrap_or(u32::MAX);
        self.shutdown_with(
            Instant::now() + per_controller.saturating_mul(count),
            Some(per_controller),
            true,
        )
    }

    pub(super) fn validate_shutdown(state: &mut State) -> io::Result<()> {
        settle_returned(state);
        for entry in state.entries.values() {
            match entry {
                Entry::Pending(_) | Entry::Quarantined { .. } | Entry::Closing { .. } => {
                    return Err(full());
                }
                Entry::Ready { lease, .. } if !idle(lease) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "controller still has namespace or lease users",
                    ));
                }
                Entry::Ready { .. } => {}
            }
        }
        Ok(())
    }

    pub(super) fn shutdown_with(
        &self,
        settle_deadline: Instant,
        per_controller: Option<Duration>,
        only_idle: bool,
    ) -> io::Result<()> {
        let (items, validation_error) = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            let validation_error = if only_idle {
                None
            } else {
                Self::validate_shutdown(&mut state).err()
            };
            if validation_error.is_none() {
                state.closing = true;
            }
            let keys: Vec<PoolKey> = state
                .entries
                .iter()
                .filter_map(|(key, entry)| match entry {
                    Entry::Ready { lease, usable, .. }
                        if idle(lease) && (!only_idle || *usable) =>
                    {
                        Some(key.clone())
                    }
                    _ => None,
                })
                .collect();
            let mut items = Vec::with_capacity(keys.len());
            for key in keys {
                let controller = Self::begin_close(&mut state, &key)?;
                items.push((key, controller));
            }
            (items, validation_error)
        };
        if items.is_empty() {
            let retire_error = if !only_idle && validation_error.is_none() {
                self.registry.retire_unowned_intents().err()
            } else {
                None
            };
            return match (validation_error, retire_error) {
                (Some(primary), Some(secondary)) => Err(io::Error::new(
                    primary.kind(),
                    format!("{primary}; unowned intent retirement failed: {secondary}"),
                )),
                (Some(error), None) | (None, Some(error)) => Err(error),
                (None, None) => Ok(()),
            };
        }
        // One udev settle for the batch; the pre-delete wait is shared, so one
        // controller's event backlog cannot consume every other controller's
        // deadline.
        if let Some((_, controller)) = items
            .iter()
            .find(|(_, controller)| controller.needs_udev_settle())
            && let Err(error) = controller.settle_udev(settle_deadline)
        {
            let mut state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            for (key, controller) in items {
                if let Some(Entry::Closing { identity, lease }) = state.entries.remove(&key) {
                    state.entries.insert(
                        key,
                        Entry::Ready {
                            identity,
                            lease,
                            controller,
                            usable: false,
                            last_used: 0,
                        },
                    );
                }
            }
            self.changed.notify_all();
            return Err(error);
        }
        // One thread per controller: a delete blocks in the kernel for every
        // namespace of its controller, and the pool capacity bounds the count.
        let worker_count = items.len();
        let results_capacity = items.len();
        let queue = Mutex::new(VecDeque::from(items));
        let results = Mutex::new(Vec::with_capacity(results_capacity));
        std::thread::scope(|scope| {
            for _ in 1..worker_count {
                let spawned = std::thread::Builder::new()
                    .name("nvme-controller-shutdown".into())
                    .spawn_scoped(scope, || {
                        Self::drain_shutdown_queue(
                            &queue,
                            &results,
                            settle_deadline,
                            per_controller,
                        );
                    });
                if spawned.is_err() {
                    break;
                }
            }
            // The caller always participates, so a spawn failure still drains
            // every controller even with fewer workers.
            Self::drain_shutdown_queue(&queue, &results, settle_deadline, per_controller);
        });
        let results = results
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        let mut first_error = None;
        for (key, controller, result) in results {
            match result {
                Ok(()) => {
                    state.entries.remove(&key);
                }
                Err(error) => {
                    if let Some(Entry::Closing { identity, lease }) = state.entries.remove(&key) {
                        state.entries.insert(
                            key,
                            Entry::Ready {
                                identity,
                                lease,
                                controller,
                                usable: false,
                                last_used: 0,
                            },
                        );
                    }
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        self.changed.notify_all();
        drop(state);
        if !only_idle
            && validation_error.is_none()
            && first_error.is_none()
            && let Err(error) = self.registry.retire_unowned_intents()
        {
            first_error = Some(error);
        }
        match (validation_error, first_error) {
            (Some(primary), Some(secondary)) => Err(io::Error::new(
                primary.kind(),
                format!("{primary}; {secondary}"),
            )),
            (Some(error), None) | (None, Some(error)) => Err(error),
            (None, None) => Ok(()),
        }
    }

    pub(super) fn drain_shutdown_queue(
        queue: &Mutex<VecDeque<(PoolKey, LiveController)>>,
        results: &Mutex<Vec<(PoolKey, LiveController, io::Result<()>)>>,
        settle_deadline: Instant,
        per_controller: Option<Duration>,
    ) {
        loop {
            let item = queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pop_front();
            let Some((key, mut controller)) = item else {
                break;
            };
            let deadline = match per_controller {
                Some(per) => Instant::now() + per,
                None => settle_deadline,
            };
            let result = controller.disconnect_after_udev_settle(deadline);
            results
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((key, controller, result));
        }
    }
}
