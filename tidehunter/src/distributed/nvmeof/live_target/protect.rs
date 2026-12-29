//! Write protection through a commissioning controller, and the drain of
//! admitted writes.
use super::*;

/// One owned controller that fences a subsystem: the kernel controller of the
/// commissioning registry, or the test double that replaces it. One body
/// drives both, so the order `connect`, per-namespace write protection,
/// `disconnect` is the sequence under test.
pub(super) enum CommissioningController {
    Live(LiveController),
    Double(hooks::Double),
}

impl CommissioningController {
    fn set_read_only_member(
        &mut self,
        nsid: u32,
        uuid: [u8; 16],
        deadline: Instant,
    ) -> io::Result<()> {
        match self {
            Self::Live(controller) => controller.set_read_only_member(nsid, uuid, deadline),
            Self::Double(double) => double.set_read_only_member(nsid, uuid, deadline),
        }
    }

    fn settle_namespace(&mut self, deadline: Instant) -> io::Result<()> {
        match self {
            Self::Live(controller) => controller.settle_namespace(deadline),
            Self::Double(double) => double.settle_namespace(deadline),
        }
    }

    fn disconnect(&mut self, deadline: Instant) -> io::Result<()> {
        match self {
            Self::Live(controller) => controller.disconnect(deadline),
            Self::Double(double) => double.disconnect(deadline),
        }
    }
}

impl LiveTargetManager {
    /// Commission every binding of one subsystem through one controller. The
    /// namespaces are write-protected through the admin queue, and the single
    /// disconnect locks every namespace disk and drains its in-flight I/O
    /// before the removal, so the kernel's initial scan cannot outlive it.
    pub(super) fn commission(
        &mut self,
        bindings: &[&LiveTargetBinding],
        retry_until: Instant,
    ) -> io::Result<()> {
        let first = bindings
            .first()
            .ok_or_else(|| invalid("empty commissioning group"))?;
        let local = LiveConnectTarget {
            nqn: first.nqn.clone(),
            uuid: first.uuid,
            nsid: first.nsid,
            bytes: first.bytes,
            block_size: first.block_size,
            address: "127.0.0.1".to_owned(),
            service: self.config.commissioning_service,
            transport: NvmeofTransport::Tcp,
            geometry: Default::default(),
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        let host_nqn = self.commissioning_host();
        // Admin-only connection: another host's controller may already be
        // attached to this subsystem, so the write-protect path must not open
        // the shared namespace block device.
        // A rejected connect left no controller, so it is made again until
        // `retry_until`, which all subsystems of one write-protect share: the
        // fence or seal request that waits for them has one time budget.
        let mut controller = retry_connect_while(
            is_retryable_protect_connect,
            &local.nqn,
            || Some(retry_until),
            || self.commissioning_controller(&local, &host_nqn, deadline),
        )?;
        let checked = bindings.iter().try_for_each(|binding| {
            controller.set_read_only_member(binding.nsid, binding.uuid, deadline)
        });
        // The kernel exposes the namespace disk from its own scan workqueue,
        // which can run after the admin commands return. Settle it before the
        // single disconnect, whose locks and in-flight drain cover the scan.
        let settled = controller.settle_namespace(deadline);
        let disconnect = controller.disconnect(Instant::now() + Duration::from_secs(20));
        // A test double outlives its failed attempt, so the next one records
        // onto the same expectation.
        if let CommissioningController::Double(double) = controller {
            self.hooks.restore_double(double);
        }
        checked?;
        settled?;
        disconnect
    }

    /// The controller that fences this subsystem: the commissioning registry's
    /// kernel controller, or the test double installed in its place.
    pub(super) fn commissioning_controller(
        &mut self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        deadline: Instant,
    ) -> io::Result<CommissioningController> {
        if let Some(mut double) = self.hooks.take_double() {
            return match double.connect(target, host_nqn, deadline) {
                Ok(()) => Ok(CommissioningController::Double(double)),
                Err(error) => {
                    self.hooks.restore_double(double);
                    Err(error)
                }
            };
        }
        let controller = self
            .commissioning
            .as_mut()
            .ok_or_else(|| invalid("missing commissioning registry"))?
            .connect_controller(target, host_nqn, random_id()?, None, deadline)?;
        Ok(CommissioningController::Live(controller))
    }

    /// Write-protect every namespace of `bindings` in the device, then mark
    /// their files sealed. Exports stay alive and readable. The caller holds
    /// the lifecycle gate and passes the bindings currently marked writable.
    pub fn write_protect(&mut self, bindings: &[LiveTargetBinding]) -> io::Result<()> {
        if bindings.is_empty() {
            return Ok(());
        }
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        let result = self.write_protect_inner(bindings);
        if let Err(error) = &result {
            self.quarantine("write-protect", &bindings[0].nqn, error);
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }

    pub(super) fn write_protect_inner(&mut self, bindings: &[LiveTargetBinding]) -> io::Result<()> {
        let mut by_subsystem: BTreeMap<&str, Vec<&LiveTargetBinding>> = BTreeMap::new();
        for binding in bindings {
            if !self.exports.iter().any(|export| export.binding == *binding) {
                return Err(invalid("unknown target binding"));
            }
            by_subsystem
                .entry(binding.nqn.as_str())
                .or_default()
                .push(binding);
        }
        let retry_until = Instant::now() + Duration::from_secs(20);
        for (nqn, group) in &by_subsystem {
            let sub = PathBuf::from("subsystems").join(nqn);
            let private_host = PathBuf::from("hosts").join(self.commissioning_host());
            let private_host_link = sub.join("allowed_hosts").join(self.commissioning_host());
            self.link_if_absent(&private_host_link, &private_host)?;
            let private_link = PathBuf::from("ports")
                .join(self.config.commissioning_port_id.to_string())
                .join("subsystems")
                .join(nqn);
            self.link_if_absent(&private_link, &sub)?;
            self.hooks.commission_group();
            let mut failure = None;
            // A fixture writes the ordinary-file attribute that stands in for
            // the kernel policy. A fixture with a commissioning double instead
            // runs the kernel sequence, with the double in place of the target.
            if self.hooks.protects_by_attribute(self.fixture) {
                for binding in group {
                    if let Err(error) = self.put(
                        &sub.join(format!("namespaces/{}", binding.nsid))
                            .join("write_protect"),
                        "1",
                    ) {
                        failure = Some(error);
                        break;
                    }
                }
            } else {
                let started = Instant::now();
                match self.commission(group, retry_until) {
                    Ok(()) => {
                        self.stats.write_protect_successes =
                            self.stats.write_protect_successes.saturating_add(1);
                        self.stats.write_protect_time_ns =
                            self.stats.write_protect_time_ns.saturating_add(
                                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                            );
                    }
                    Err(error) => failure = Some(error),
                }
            }
            self.remove_link(&private_link)?;
            self.remove_link(&private_host_link)?;
            if let Some(error) = failure {
                return Err(error);
            }
        }
        let files = bindings
            .iter()
            .map(|binding| {
                self.exports
                    .iter()
                    .find(|export| export.binding == *binding)
                    .map(|export| &export.file)
                    .ok_or_else(|| invalid("unknown target binding"))
            })
            .collect::<io::Result<Vec<_>>>()?;
        self.write_sealed_all(files)?;
        self.sealed_directory.sync_all()?;
        for binding in bindings {
            if let Some(export) = self
                .exports
                .iter_mut()
                .find(|export| export.binding == *binding)
            {
                export.readonly = true;
                export.binding.readonly = true;
            }
        }
        self.stats.fence_count = self.stats.fence_count.saturating_add(1);
        Ok(())
    }

    /// Record the sealed marker of each binding's file without protecting its
    /// namespace, for files no writer is left on
    /// (`PartitionLog::live_file_passed`). Retirement cleanup needs the marker,
    /// and no later open exports the file writable again.
    pub fn mark_sealed(&mut self, bindings: &[LiveTargetBinding]) -> io::Result<()> {
        if bindings.is_empty() {
            return Ok(());
        }
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        let files: HashMap<(&str, u32), &Export> = self
            .exports
            .iter()
            .map(|export| ((export.binding.nqn.as_str(), export.binding.nsid), export))
            .collect();
        let result = bindings
            .iter()
            .map(|binding| {
                files
                    .get(&(binding.nqn.as_str(), binding.nsid))
                    .filter(|export| export.binding == *binding)
                    .map(|export| &export.file)
                    .ok_or_else(|| invalid("unknown target binding"))
            })
            .collect::<io::Result<Vec<_>>>()
            .and_then(|marked| self.write_sealed_all(marked))
            .and_then(|()| self.sealed_directory.sync_all());
        drop(files);
        if let Err(error) = &result {
            self.quarantine("mark sealed", &bindings[0].nqn, error);
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }

    /// Wait for every command the target admitted on `bindings`, by disabling
    /// and re-enabling each namespace: the kernel's disable returns only after
    /// the last one completed. Write protection refuses only commands that
    /// arrive later and stays on the namespace across the toggle, so after
    /// `write_protect` and this call no write can reach the files any more.
    pub fn drain(&mut self, bindings: &[LiveTargetBinding]) -> io::Result<()> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        let result = bindings.iter().try_for_each(|binding| {
            self.hooks.drain();
            let enable = PathBuf::from("subsystems")
                .join(&binding.nqn)
                .join(format!("namespaces/{}/enable", binding.nsid));
            self.put(&enable, "0")?;
            self.put(&enable, "1")
        });
        if let Err(error) = &result {
            self.quarantine("drain", &bindings[0].nqn, error);
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }
}
