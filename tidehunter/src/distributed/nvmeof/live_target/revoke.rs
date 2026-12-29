//! Unpublishing, tearing down and revoking exports.
use super::*;

impl LiveTargetManager {
    /// The export of each binding, as positions in `exports`. One index serves
    /// the whole batch: a search per binding grows with their product.
    pub(super) fn find_exports<'a>(
        &self,
        bindings: impl ExactSizeIterator<Item = &'a LiveTargetBinding>,
    ) -> io::Result<Vec<usize>> {
        let index: HashMap<(&str, u32), usize> = self
            .exports
            .iter()
            .enumerate()
            .map(|(at, export)| ((export.binding.nqn.as_str(), export.binding.nsid), at))
            .collect();
        bindings
            .map(|binding| {
                index
                    .get(&(binding.nqn.as_str(), binding.nsid))
                    .copied()
                    .filter(|&at| self.exports[at].binding == *binding)
                    .ok_or_else(|| invalid("unknown target binding"))
            })
            .collect()
    }

    /// The owned subsystems not in `keep_nqns`, found by scanning the configfs
    /// scope, so a partial or orphaned subsystem is named even when no export
    /// entry knows it.
    pub fn owned_subsystem_nqns_except(&self, keep_nqns: &[String]) -> io::Result<Vec<String>> {
        let prefix = format!("{}sub-", self.scope);
        let subsystems = self.configfs.join("subsystems");
        let mut owned = Vec::new();
        for entry in configfs_entries(&subsystems)? {
            let name = entry.file_name();
            if name.as_bytes().starts_with(prefix.as_bytes())
                && !keep_nqns
                    .iter()
                    .any(|nqn| nqn.as_bytes() == name.as_bytes())
            {
                owned.push(name.to_string_lossy().into_owned());
            }
        }
        Ok(owned)
    }

    /// Owned archive shard subsystem NQNs currently present in configfs.
    pub fn owned_archive_subsystem_nqns(&self) -> io::Result<Vec<String>> {
        let prefix = format!("{}sub-arch-", self.scope);
        let mut owned = self.owned_subsystem_nqns_except(&[])?;
        owned.retain(|nqn| nqn.starts_with(&prefix));
        Ok(owned)
    }

    /// Unpublish the subsystems a new archive replaced and leave their removal
    /// to the deferred teardown.
    pub fn supersede_subsystems(&mut self, nqns: &[String]) -> io::Result<()> {
        self.unpublish_subsystems(nqns)?;
        self.superseded.extend(nqns.iter().cloned());
        Ok(())
    }

    pub fn is_superseded(&self, nqn: &str) -> bool {
        self.superseded.contains(nqn)
    }

    /// Remove the port links of the named owned subsystems: nvmet deletes every
    /// controller attached through them (`nvmet_port_del_ctrls`), and no new
    /// one can attach. The namespaces stay enabled until `teardown_step`
    /// removes them.
    pub fn unpublish_subsystems(&mut self, nqns: &[String]) -> io::Result<()> {
        self.check_owned(nqns)?;
        for nqn in nqns {
            for port in [self.config.port_id, self.config.commissioning_port_id] {
                self.remove_link_if_present(
                    &PathBuf::from("ports")
                        .join(port.to_string())
                        .join("subsystems")
                        .join(nqn),
                )?;
            }
            self.unpublished.insert(nqn.clone());
        }
        Ok(())
    }

    /// Tear down the named owned subsystems and drop their exports and pins.
    /// Idempotent: a missing subsystem is skipped.
    pub fn revoke_subsystems(&mut self, nqns: &[String]) -> io::Result<()> {
        self.teardown_step(&mut Teardown::new(nqns), usize::MAX)
            .map(drop)
    }

    /// `revoke_subsystems` for at most `limit` namespaces, so a caller can
    /// release the lifecycle gate between steps. Returns whether all the named
    /// subsystems are gone.
    pub fn teardown_step(&mut self, teardown: &mut Teardown<'_>, limit: usize) -> io::Result<bool> {
        self.check_owned(teardown.nqns)?;
        let result = self.teardown_listed(teardown, limit);
        // The caller retries; the count shows the failure in the metrics.
        if result.is_err() {
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }

    pub(super) fn teardown_listed(
        &mut self,
        teardown: &mut Teardown<'_>,
        limit: usize,
    ) -> io::Result<bool> {
        let mut budget = limit;
        while let Some((nqn, rest)) = teardown.nqns.split_first() {
            if !self.teardown_owned_subsystem(nqn, &mut teardown.namespaces, &mut budget)? {
                return Ok(false);
            }
            self.exports.retain(|export| export.binding.nqn != *nqn);
            self.pins.retain(|(owner, _), _| owner != nqn);
            self.unpublished.remove(nqn);
            self.superseded.remove(nqn);
            teardown.nqns = rest;
        }
        Ok(true)
    }

    pub(super) fn check_owned(&self, nqns: &[String]) -> io::Result<()> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        let prefix = format!("{}sub-", self.scope);
        if nqns.iter().any(|nqn| !nqn.starts_with(&prefix)) {
            return Err(invalid("subsystem belongs to another owner"));
        }
        Ok(())
    }

    /// Disable and remove one owned subsystem in the configfs order: unlink
    /// its port links, disable and remove its namespaces, remove its
    /// allowed-host links, then remove the subsystem directory. It takes at
    /// most `budget` namespaces and returns whether the subsystem is gone.
    /// `listed` holds the namespaces of the last listing that are left.
    pub(super) fn teardown_owned_subsystem(
        &mut self,
        nqn: &str,
        listed: &mut std::vec::IntoIter<OsString>,
        budget: &mut usize,
    ) -> io::Result<bool> {
        let sub = PathBuf::from("subsystems").join(nqn);
        let ns_root = sub.join("namespaces");
        let mut sealed = false;
        // One at a time: nvmet holds a global lock over every enable and
        // disable, so threads would not overlap them.
        let emptied = loop {
            if listed.as_slice().is_empty() {
                for port in [self.config.port_id, self.config.commissioning_port_id] {
                    self.remove_link_if_present(
                        &PathBuf::from("ports")
                            .join(port.to_string())
                            .join("subsystems")
                            .join(nqn),
                    )?;
                }
                let names: Vec<_> = configfs_entries(&self.full(&ns_root)?)?
                    .into_iter()
                    .map(|entry| entry.file_name())
                    .collect();
                if names.is_empty() {
                    break true;
                }
                *listed = names.into_iter();
                // Markers that another step or process published are durable
                // from here; only one published below syncs again.
                self.sealed_directory.sync_all()?;
            }
            if *budget == 0 {
                break false;
            }
            let Some(ns_name) = listed.next() else {
                continue;
            };
            let ns = ns_root.join(&ns_name);
            // The listing can be older than this hold of the lifecycle gate:
            // a retirement may have removed the namespace since.
            match fs::symlink_metadata(self.full(&ns)?) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(path_error("inspect configfs namespace", &ns, error)),
            }
            let nsid = ns_name.to_str().and_then(|name| name.parse::<u32>().ok());
            if let Some(published) = self.seal_enabled_namespace(nqn, &ns, nsid)? {
                self.put(&ns.join("enable"), "0")?;
                sealed |= published;
            }
            self.remove_dir(&ns)?;
            if let Some(nsid) = nsid {
                self.forget_export(nqn, nsid);
            }
            *budget -= 1;
        };
        if sealed {
            self.sealed_directory.sync_all()?;
        }
        if !emptied {
            return Ok(false);
        }
        let allowed = sub.join("allowed_hosts");
        for entry in configfs_entries(&self.full(&allowed)?)? {
            self.remove_link(&allowed.join(entry.file_name()))?;
        }
        if fs::symlink_metadata(self.full(&sub)?).is_ok() {
            self.remove_dir(&sub)?;
        }
        Ok(true)
    }

    /// Before an enabled namespace is removed: its attributes must match the
    /// export, and its file gets a sealed marker; one this process did not
    /// export must have a marker already. Returns `None` for one that is not
    /// enabled, else whether this call published its marker, which the caller
    /// then syncs. The file itself may be unlinked already.
    pub(super) fn seal_enabled_namespace(
        &self,
        nqn: &str,
        ns: &Path,
        nsid: Option<u32>,
    ) -> io::Result<Option<bool>> {
        let ns_full = self.full(ns)?;
        if optional_attribute(&ns_full.join("enable"))?.as_deref() != Some("1") {
            return Ok(None);
        }
        let mut published = false;
        if let Some(export) = self
            .exports
            .iter()
            .find(|export| export.binding.nqn == nqn && Some(export.binding.nsid) == nsid)
        {
            if attribute(&ns_full.join("device_uuid"))? != uuid(export.binding.uuid)
                || attribute(&ns_full.join("device_path"))?
                    != export
                        .file
                        .path
                        .to_str()
                        .ok_or_else(|| invalid("invalid WAL path"))?
            {
                return Err(invalid("namespace identity changed"));
            }
            published = self.write_sealed(&export.file)?;
        } else {
            let path = optional_attribute(&ns_full.join("device_path"))?
                .ok_or_else(|| invalid("enabled namespace has no device path"))?;
            if path.is_empty() || self.sealed_file(Path::new(&path))?.is_none() {
                return Err(invalid("enabled namespace has no sealed marker"));
            }
        }
        Ok(Some(published))
    }

    pub(super) fn forget_export(&mut self, nqn: &str, nsid: u32) {
        self.exports
            .retain(|export| export.binding.nqn != nqn || export.binding.nsid != nsid);
        self.pins.remove(&(nqn.to_owned(), nsid));
    }

    /// Remove the exports of one WAL file that wait in an unpublished
    /// subsystem ahead of the deferred teardown: the file is about to be
    /// exported again or is unlinked. The teardown removes the subsystem.
    pub(in crate::distributed) fn revoke_unpublished_file(
        &mut self,
        path: &Path,
    ) -> io::Result<()> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        let waiting: Vec<(String, u32)> = self
            .exports
            .iter()
            .filter(|export| {
                export.file.path == path && self.unpublished.contains(&export.binding.nqn)
            })
            .map(|export| (export.binding.nqn.clone(), export.binding.nsid))
            .collect();
        for (nqn, nsid) in waiting {
            let ns = PathBuf::from("subsystems")
                .join(&nqn)
                .join(format!("namespaces/{nsid}"));
            if fs::symlink_metadata(self.full(&ns)?).is_ok() {
                if self
                    .seal_enabled_namespace(&nqn, &ns, Some(nsid))?
                    .is_some()
                {
                    self.put(&ns.join("enable"), "0")?;
                    self.sealed_directory.sync_all()?;
                }
                self.remove_dir(&ns)?;
            }
            self.forget_export(&nqn, nsid);
        }
        Ok(())
    }

    /// Revoke several bindings with one catalog pass.
    pub fn revoke_all(&mut self, bindings: &[&LiveTargetBinding]) -> io::Result<()> {
        if bindings.is_empty() {
            return Ok(());
        }
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        let selected = self.find_exports(bindings.iter().copied())?;
        let result = self.revoke_all_inner(&selected, true);
        if let Err(error) = &result {
            self.quarantine("revoke", &bindings[0].nqn, error);
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }

    /// Revoke one export and its namespace, keeping the subsystem even when it
    /// becomes empty. Archive retirement uses this so the coordinator can
    /// disconnect the shard controller before `DeleteArchiveShard` removes the
    /// subsystem.
    pub fn revoke_namespace_only(&mut self, binding: &LiveTargetBinding) -> io::Result<()> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        let selected = self.find_exports(std::iter::once(binding))?;
        let result = self.revoke_all_inner(&selected, false);
        if let Err(error) = &result {
            self.quarantine(
                "revoke namespace",
                format_args!("{} nsid {}", binding.nqn, binding.nsid),
                error,
            );
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }

    pub(super) fn revoke_all_inner(
        &mut self,
        selected: &[usize],
        remove_empty_subsystem: bool,
    ) -> io::Result<()> {
        let mut revoked = vec![false; self.exports.len()];
        for &at in selected {
            revoked[at] = true;
        }
        let mut empty = Vec::new();
        if remove_empty_subsystem {
            // Subsystems that keep an export, then those of the batch that keep
            // none, each once.
            let mut seen: HashSet<&str> = self
                .exports
                .iter()
                .zip(&revoked)
                .filter(|(_, revoked)| !**revoked)
                .map(|(export, _)| export.binding.nqn.as_str())
                .collect();
            empty.extend(
                selected
                    .iter()
                    .map(|&at| self.exports[at].binding.nqn.as_str())
                    .filter(|nqn| seen.insert(nqn)),
            );
            for nqn in &empty {
                for port in [self.config.port_id, self.config.commissioning_port_id] {
                    self.remove_link_if_present(
                        &PathBuf::from("ports")
                            .join(port.to_string())
                            .join("subsystems")
                            .join(nqn),
                    )?;
                }
            }
        }
        let mut sealed = false;
        for &at in selected {
            let Export {
                binding,
                file,
                readonly,
            } = &self.exports[at];
            let ns = PathBuf::from("subsystems")
                .join(&binding.nqn)
                .join(format!("namespaces/{}", binding.nsid));
            let ns_full = self.full(&ns)?;
            if fs::symlink_metadata(&ns_full).is_ok() {
                let enabled = optional_attribute(&ns_full.join("enable"))?.as_deref() == Some("1");
                if enabled {
                    if attribute(&ns_full.join("device_uuid"))? != uuid(binding.uuid)
                        || attribute(&ns_full.join("device_path"))?
                            != file
                                .path
                                .to_str()
                                .ok_or_else(|| invalid("invalid WAL path"))?
                    {
                        return Err(invalid("namespace identity changed"));
                    }
                    // The namespace name alone cannot authenticate its
                    // backing inode after a crash or pathname replacement.
                    drop(self.file(file)?);
                }
                // A file that was ever enabled writable must never regain a
                // writable capability, even after its export is removed.
                if !readonly {
                    self.write_sealed(file)?;
                    sealed = true;
                }
                if enabled {
                    self.put(&ns.join("enable"), "0")?;
                }
                self.remove_dir(&ns)?;
            }
        }
        if sealed {
            self.sealed_directory.sync_all()?;
        }
        for nqn in &empty {
            let sub = PathBuf::from("subsystems").join(nqn);
            let allowed = sub.join("allowed_hosts");
            if let Ok(entries) = fs::read_dir(self.full(&allowed)?) {
                let names: Vec<_> = entries
                    .filter_map(Result::ok)
                    .map(|e| e.file_name())
                    .collect();
                for name in names {
                    self.remove_link(&allowed.join(name))?;
                }
            }
            // `namespaces` and `allowed_hosts` are configfs default groups: the
            // kernel refuses to remove them (EPERM) and deletes them with the
            // subsystem directory.
            if fs::symlink_metadata(self.full(&sub)?).is_ok() {
                self.remove_dir(&sub)?;
            }
        }
        drop(empty);
        let mut revoked = revoked.into_iter();
        let pins = &mut self.pins;
        self.exports.retain(|export| {
            let keep = revoked.next() != Some(true);
            if !keep {
                pins.remove(&(export.binding.nqn.clone(), export.binding.nsid));
            }
            keep
        });
        Ok(())
    }

    /// Current process counters and owned namespaces. Fixture counters never
    /// claim actual kernel disable/drain or RO commissioning.
    ///
    /// The export entries are counted: an entry is added after its namespace
    /// exists and dropped when its teardown completes, so a failed teardown
    /// keeps counting until its retry. The coordinator asks after every fence,
    /// and an `lstat` per namespace grows with the database.
    pub fn stats(&self) -> io::Result<LiveTargetStats> {
        let mut stats = self.stats.clone();
        stats.owned_namespace_count = self.exports.len() as u64;
        Ok(stats)
    }

    /// Explicit shutdown; callers must first retire initiator read pins.
    pub fn shutdown(&mut self) -> io::Result<()> {
        let result = (|| {
            if !self.fixture {
                // A failed or timed-out commissioning attempt may still own a
                // controller. Reopening the registry reconciles its durable
                // intents before the scoped objects are removed.
                let path = self.config.state_dir.join(COMMISSIONING_DIRECTORY);
                drop(self.commissioning.take());
                self.commissioning =
                    Some(LiveConnectionRegistry::open(&path, RegistryMode::Retire)?);
            }
            self.reconcile()
        })();
        match &result {
            Ok(()) => {
                self.poisoned.get_or_insert_with(|| "shut down".to_owned());
            }
            Err(error) => {
                let scope = self.scope.clone();
                self.quarantine("shut down", scope, error);
            }
        }
        if result.is_err() {
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }
}
