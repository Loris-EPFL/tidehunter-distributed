//! Cached or new controller for a target, within the pool limits and the
//! device budget.
use super::*;

#[derive(Debug)]
pub(crate) struct ControllerBudgetExhausted {
    pub(crate) geometry: LiveQueueGeometry,
    pub(crate) used: (u64, u64),
    pub(crate) requested: (u64, u64),
    pub(crate) budget: ControllerResourceBudget,
}

impl std::fmt::Display for ControllerBudgetExhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "live controller resource bound exhausted: adding controller geometry {io}/{size} \
             needs {add_mr} MRs and {add_qp} QPs; pool uses {used_mr}/{used_qp}; \
             bound is {max_mr} MRs and {max_qp} QPs ({capacity} controllers of this geometry)",
            io = self.geometry.io_queues,
            size = self.geometry.queue_size,
            add_mr = self.requested.0,
            add_qp = self.requested.1,
            used_mr = self.used.0,
            used_qp = self.used.1,
            max_mr = self.budget.max_mr,
            max_qp = self.budget.max_qp,
            capacity = self.budget.max_controllers(self.geometry),
        )
    }
}

impl std::error::Error for ControllerBudgetExhausted {}

/// Whether `error` carries the typed pool resource-bound marker, walking the
/// source chain so a context wrapper still classifies.
pub(crate) fn controller_budget_exhausted(error: &io::Error) -> bool {
    super::live_connect::error_chain_contains::<ControllerBudgetExhausted>(error)
}

pub(super) fn resource_bound_error(
    budget: ControllerResourceBudget,
    used: (u64, u64),
    requested: (u64, u64),
    geometry: LiveQueueGeometry,
) -> io::Error {
    io::Error::new(
        io::ErrorKind::OutOfMemory,
        ControllerBudgetExhausted {
            geometry,
            used,
            requested,
            budget,
        },
    )
}

fn resources_of<'a>(identities: impl Iterator<Item = &'a Identity>) -> (u64, u64) {
    identities
        .map(|identity| controller_resources(identity.target.geometry))
        .fold((0u64, 0u64), |(mr, qp), (add_mr, add_qp)| {
            (mr.saturating_add(add_mr), qp.saturating_add(add_qp))
        })
}

pub(super) fn state_resource_usage(state: &State) -> (u64, u64) {
    resources_of(state.entries.values().map(|entry| match entry {
        Entry::Pending(identity)
        | Entry::Closing { identity, .. }
        | Entry::Ready { identity, .. }
        | Entry::Quarantined { identity, .. } => identity,
    }))
}

/// What deleting every idle controller would free.
fn idle_resource_usage(state: &State) -> (u64, u64) {
    resources_of(state.entries.values().filter_map(|entry| match entry {
        Entry::Ready {
            identity, lease, ..
        } if idle(lease) => Some(identity),
        _ => None,
    }))
}

/// The least recently acquired idle controller, if one exists. One whose delete
/// failed is taken only when no other is idle: it would otherwise be tried
/// again before every other one.
pub(super) fn idle_lru(state: &State) -> Option<PoolKey> {
    state
        .entries
        .iter()
        .filter_map(|(name, entry)| match entry {
            Entry::Ready {
                lease,
                usable,
                last_used,
                ..
            } if idle(lease) => Some(((!usable, *last_used), name)),
            _ => None,
        })
        .min_by_key(|(order, _)| *order)
        .map(|(_, name)| name.clone())
}

impl LiveControllerPool {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn connect(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<(LiveController, LiveNamespaceBinding)> {
        if let Some(error) = self.hooks.before_connect() {
            return Err(error);
        }
        if let Some(connected) = self.fixture.connect(&self.registry, target, access)? {
            return Ok(connected);
        }
        self.registry.connect(
            target,
            host_nqn,
            host_id,
            access,
            owner_incarnation,
            deadline,
        )
    }

    /// File grant: tag the subsystem controller with the WAL subsystem it
    /// serves, so a retirement evicts the controller of its victims.
    /// `adoption` is explicit at each call: a recovery acquisition adopts only
    /// a controller whose intent records the owner incarnation this reopen sees.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn acquire_file(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
        file: (u32, u64, u64),
    ) -> io::Result<(
        Arc<LiveControllerLease>,
        LivePoolAcquisition,
        LivePoolTimings,
    )> {
        self.acquire_inner(
            target,
            host_nqn,
            host_id,
            access,
            owner_incarnation,
            deadline,
            Some(file),
        )
    }

    pub(crate) fn acquire_shared(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<(
        Arc<LiveControllerLease>,
        LivePoolAcquisition,
        LivePoolTimings,
    )> {
        self.acquire_inner(
            target,
            host_nqn,
            host_id,
            access,
            owner_incarnation,
            deadline,
            None,
        )
    }

    /// The initiator device budget for `transport`, or `None` when the
    /// transport has no MR/QP limit (TCP). The archive open uses the same
    /// budget and accounting as the live controller pool. The device is the
    /// one that serves the route to the first target asked about, `peer`.
    pub(crate) fn resource_budget(
        &self,
        transport: NvmeofTransport,
        peer: (&str, u16),
    ) -> io::Result<Option<ControllerResourceBudget>> {
        self.resolve_resource_budget(transport, peer)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn resolve_resource_budget(
        &self,
        transport: NvmeofTransport,
        peer: (&str, u16),
    ) -> io::Result<Option<ControllerResourceBudget>> {
        if let Some(budget) = self.resource_budget {
            return Ok(Some(budget));
        }
        if transport != NvmeofTransport::Rdma {
            return Ok(None);
        }
        let cached =
            self.rdma_budget
                .get_or_init(|| match probe_rdma_budget(local_address_to(peer)) {
                    Ok(Some(budget)) => Ok(budget),
                    Ok(None) => Err((
                        io::ErrorKind::NotFound,
                        "RDMA controller budget unavailable: no RDMA device".to_owned(),
                    )),
                    Err(error) => Err((error.kind(), error.to_string())),
                });
        match cached {
            Ok(budget) => Ok(Some(*budget)),
            Err((kind, message)) => Err(io::Error::new(*kind, message.clone())),
        }
    }

    pub(super) fn enforce_adopt_budget(
        &self,
        budget: Option<ControllerResourceBudget>,
    ) -> io::Result<()> {
        let mut checked = self
            .adopt_budget
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        if *checked == Some(budget) {
            return Ok(());
        }
        // Relaxed: see `raise_capacity`.
        self.registry
            .enforce_adopt_budget(budget, self.capacity.load(Ordering::Relaxed))?;
        *checked = Some(budget);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn acquire_inner(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
        file: Option<(u32, u64, u64)>,
    ) -> io::Result<(
        Arc<LiveControllerLease>,
        LivePoolAcquisition,
        LivePoolTimings,
    )> {
        let resource_budget =
            self.resolve_resource_budget(target.transport, (&target.address, target.service))?;
        self.enforce_adopt_budget(resource_budget)?;
        let identity = Identity::of_subsystem(target, host_nqn, host_id, file);
        let mut timings = LivePoolTimings::default();
        if let Some(lease) =
            self.reserve_entry(target, &identity, resource_budget, deadline, &mut timings)?
        {
            return Ok((lease, LivePoolAcquisition::Reused, timings));
        }
        let started = Instant::now();
        let result = self.connect(
            target,
            host_nqn,
            host_id,
            access,
            owner_incarnation,
            deadline,
        );
        let connect_time = started.elapsed();
        let lease = self.settle_connect(target, identity, result)?;
        timings.connect = Some(connect_time);
        Ok((lease, LivePoolAcquisition::Connected, timings))
    }

    /// Decide under the pool lock, waiting for and evicting other controllers
    /// as needed: the cached lease of the subsystem, or `None` once a `Pending`
    /// entry reserves its place for the caller's connect.
    fn reserve_entry(
        &self,
        target: &LiveConnectTarget,
        identity: &Identity,
        resource_budget: Option<ControllerResourceBudget>,
        deadline: Instant,
        timings: &mut LivePoolTimings,
    ) -> io::Result<Option<Arc<LiveControllerLease>>> {
        let key = &identity.target.nqn;
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        loop {
            if state.closing {
                return Err(invalid("controller pool is closing"));
            }
            if Instant::now() >= deadline {
                return Err(timeout());
            }
            settle_returned(&mut state);
            match state.entries.get(key) {
                Some(Entry::Ready {
                    lease,
                    usable: false,
                    ..
                }) if idle(lease) => {
                    // A delete failed and kept the controller: try it again.
                    let (next, result) = self.delete_entry(state, key, deadline)?;
                    state = next;
                    result?;
                }
                Some(Entry::Ready { .. }) => return Self::reuse(&mut state, identity).map(Some),
                Some(entry @ (Entry::Pending(_) | Entry::Closing { .. })) => {
                    if let Entry::Pending(current) = entry
                        && current != identity
                    {
                        return Err(invalid("controller identity conflicts with pending target"));
                    }
                    state = self.wait_for_change(state, deadline)?;
                }
                Some(Entry::Quarantined { cause, .. }) => {
                    // The next connect clears a completed outcome: it adopts
                    // the controller its intent names, or retires it. A worker
                    // that still runs can create a controller: its intent
                    // stays sealed until it returns. A registry that could not
                    // be read is read again.
                    if *cause == QuarantineCause::WorkerUncertain
                        || (*cause == QuarantineCause::RegistryUnknown
                            && self
                                .registry
                                .has_intent(&target.nqn, &identity.host_nqn)
                                .is_err())
                    {
                        return Err(invalid("connection outcome remains quarantined"));
                    }
                    // The freed slot and pending count change: decide again.
                    state.entries.remove(key);
                }
                None => {
                    let Some(victim) =
                        self.victim_for(&state, target, identity, resource_budget)?
                    else {
                        // The pool entry now accounts for this identity's
                        // resources; release any kept pre-existing reservation.
                        self.registry.take_adopt_reserved_for_identity(
                            target,
                            &identity.host_nqn,
                            identity.host_id,
                        )?;
                        state.clock = state.clock.wrapping_add(1);
                        state
                            .entries
                            .insert(key.clone(), Entry::Pending(identity.clone()));
                        return Ok(None);
                    };
                    let started = Instant::now();
                    let (next, result) = self.delete_entry(state, &victim, deadline)?;
                    state = next;
                    timings.disconnect = Some(started.elapsed());
                    result?;
                    // The freed slot may have been taken, or the wanted key
                    // created, while the lock was released: decide again.
                }
            }
        }
    }

    /// The lease of the `Ready` entry of `identity`'s subsystem.
    fn reuse(state: &mut State, identity: &Identity) -> io::Result<Arc<LiveControllerLease>> {
        let now = state.clock.wrapping_add(1);
        let Some(Entry::Ready {
            identity: current,
            lease,
            usable,
            last_used,
            ..
        }) = state.entries.get_mut(&identity.target.nqn)
        else {
            return Err(invalid("controller pool accounting changed"));
        };
        if !*usable {
            return Err(invalid("controller is quarantined"));
        }
        if current != identity {
            return Err(invalid("controller identity conflicts with cached target"));
        }
        *last_used = now;
        let lease = lease.clone();
        state.clock = now;
        Ok(lease)
    }

    /// Park until the pool changes.
    fn wait_for_change<'a>(
        &self,
        mut state: MutexGuard<'a, State>,
        deadline: Instant,
    ) -> io::Result<MutexGuard<'a, State>> {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .ok_or_else(timeout)?;
        state.hooks.parked(&self.changed);
        let (state, wait) = self
            .changed
            .wait_timeout(state, remaining)
            .map_err(|_| invalid("controller pool poisoned"))?;
        if wait.timed_out() {
            return Err(timeout());
        }
        Ok(state)
    }

    /// The idle controller to delete before a new one for `identity` fits the
    /// pending, device and entry limits; `None` when it fits now.
    fn victim_for(
        &self,
        state: &State,
        target: &LiveConnectTarget,
        identity: &Identity,
        resource_budget: Option<ControllerResourceBudget>,
    ) -> io::Result<Option<PoolKey>> {
        let pending = state
            .entries
            .values()
            .filter(|e| matches!(e, Entry::Pending(_) | Entry::Quarantined { .. }))
            .count();
        if pending >= self.max_pending {
            return Err(full());
        }
        if let Some(budget) = resource_budget {
            let requested = controller_resources(identity.target.geometry);
            // Kept pre-existing intents still own live kernel controllers.
            // Count them until this acquisition adopts or retires the matching
            // identity.
            let reserved = self.registry.adopt_reserved_resources()?;
            let matching = self.registry.adopt_reserved_for_identity(
                target,
                &identity.host_nqn,
                identity.host_id,
            )?;
            let state_used = state_resource_usage(state);
            let used = (
                state_used
                    .0
                    .saturating_add(reserved.0.saturating_sub(matching.0)),
                state_used
                    .1
                    .saturating_add(reserved.1.saturating_sub(matching.1)),
            );
            if used.0.saturating_add(requested.0) > budget.max_mr
                || used.1.saturating_add(requested.1) > budget.max_qp
            {
                // Idle controllers make room, one at a time, if together they
                // hold enough: otherwise none is disconnected for nothing.
                let idle = idle_resource_usage(state);
                if used.0.saturating_sub(idle.0).saturating_add(requested.0) <= budget.max_mr
                    && used.1.saturating_sub(idle.1).saturating_add(requested.1) <= budget.max_qp
                    && let Some(victim) = idle_lru(state)
                {
                    return Ok(Some(victim));
                }
                return Err(resource_bound_error(
                    budget,
                    used,
                    requested,
                    identity.target.geometry,
                ));
            }
        }
        // Relaxed: see `raise_capacity`.
        if state.entries.len() < self.capacity.load(Ordering::Relaxed) {
            return Ok(None);
        }
        idle_lru(state).map(Some).ok_or_else(full)
    }

    /// Replace the caller's `Pending` entry by the outcome of its connect.
    fn settle_connect(
        &self,
        target: &LiveConnectTarget,
        identity: Identity,
        result: io::Result<(LiveController, LiveNamespaceBinding)>,
    ) -> io::Result<Arc<LiveControllerLease>> {
        let key = identity.target.nqn.clone();
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        let error = match result {
            Ok((controller, binding)) => {
                let lease = Arc::new(LiveControllerLease {
                    binding,
                    pin: Arc::new(()),
                    instance: controller.instance(),
                    resolver: controller.resolver(),
                    namespaces: Mutex::new(HashMap::new()),
                    fixture: self.fixture.lease(target)?,
                    hooks: Default::default(),
                });
                let last_used = state.clock;
                state.entries.insert(
                    key,
                    Entry::Ready {
                        identity,
                        lease: lease.clone(),
                        controller,
                        usable: true,
                        last_used,
                    },
                );
                self.notify_changed();
                return Ok(lease);
            }
            Err(error) => error,
        };
        // Every failure after intent publication can leave a controller or a
        // late worker, not just timeouts. An unreadable registry is also
        // unknown; release capacity only on confirmed absence.
        let late = super::live_connect::connect_worker_uncertain(&error);
        let cause = if late.is_some() {
            // A late worker can still create a controller even when the intent
            // currently reads absent.
            Some(QuarantineCause::WorkerUncertain)
        } else {
            match self.registry.has_intent(&target.nqn, &identity.host_nqn) {
                // No kernel intent exists: the failed connect left no
                // controller.
                Ok(false) => None,
                Ok(true) => Some(QuarantineCause::Completed),
                Err(_) => Some(QuarantineCause::RegistryUnknown),
            }
        };
        match cause {
            Some(cause) => state.entries.insert(
                key,
                Entry::Quarantined {
                    cause,
                    late,
                    identity,
                },
            ),
            None => state.entries.remove(&key),
        };
        self.notify_changed();
        Err(error)
    }
}
