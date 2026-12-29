use super::*;

/// One adoption decision made under the admission lock. The controllers are
/// built but not retired inside the lock, so a slow teardown cannot block a
/// concurrent `reserve` or `remove_intent`.
pub(super) enum AdoptionPlan {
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

impl LiveConnectionRegistry {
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
        for (path, intent) in self.intents()? {
            remaining(deadline)?;
            // Intents this process published or adopted are already accounted
            // by the pool's own entries; never retire or double-count them.
            if own.contains(&path) || adopted.contains(&path) {
                continue;
            }
            let resources =
                crate::distributed::nvmeof::live_pool::controller_resources(intent.target.geometry);
            let fits = kept_count < capacity
                && budget.is_none_or(|budget| {
                    used.0.saturating_add(resources.0) <= budget.max_mr
                        && used.1.saturating_add(resources.1) <= budget.max_qp
                });
            if !fits {
                self.reconcile_retire_intent(&path, &intent, deadline, false, false)?;
                continue;
            }
            if self.keep_one_matching_controller(&path, &intent, deadline)? {
                kept_count += 1;
                used = (
                    used.0.saturating_add(resources.0),
                    used.1.saturating_add(resources.1),
                );
                kept.insert(path, KeptAdoptIntent { intent, resources });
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

    /// Under the admission lock, find the durable intent for this identity and
    /// decide whether its live controller may be adopted. The caller resolves
    /// the namespace after this returns; a resolve failure retires the
    /// controller and removes the intent before a fresh connect.
    pub(in super::super) fn try_adopt_controller(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        deadline: Instant,
    ) -> io::Result<Option<LiveController>> {
        let plan = {
            let _guard = self
                .inner
                .admission
                .lock()
                .map_err(|_| invalid("registry lock poisoned"))?;
            if self.inner.uncertain.load(Ordering::Acquire) {
                return Err(invalid("registry durability is uncertain"));
            }
            remaining(deadline)?;
            let Some((intent_path, intent)) = self.intents()?.into_iter().find(|(_, intent)| {
                intent.target.nqn == target.nqn
                    && intent.host_nqn == host_nqn
                    && intent.host_id == host_id
            }) else {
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
            if !compatible {
                let retire = self
                    .matching_controllers(&intent)?
                    .into_iter()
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
                let mut controllers = self
                    .matching_controllers(&intent)?
                    .into_iter()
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
                if controllers.is_empty() {
                    AdoptionPlan::Declined {
                        retire: Vec::new(),
                        intent_path,
                    }
                } else {
                    let kept = controllers.iter().position(|(controller, live)| {
                        *live
                            && controller.verify().is_ok()
                            && controller.verify_queue_geometry().is_ok()
                    });
                    match kept {
                        Some(index) => {
                            let (mut controller, _) = controllers.swap_remove(index);
                            // The controller was verified against the intent's
                            // member. The caller resolves a different namespace
                            // of the same subsystem, and compatibility already
                            // proved every controller-defining field equal.
                            let resolver = Arc::get_mut(&mut controller.resolver)
                                .ok_or_else(|| invalid("adopted controller resolver is shared"))?;
                            resolver.target = target.clone();
                            AdoptionPlan::Adopt {
                                controller: Box::new(controller),
                                retire: controllers.into_iter().map(|(c, _)| c).collect(),
                                intent_path,
                            }
                        }
                        None => AdoptionPlan::Declined {
                            retire: controllers.into_iter().map(|(c, _)| c).collect(),
                            intent_path,
                        },
                    }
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
}
