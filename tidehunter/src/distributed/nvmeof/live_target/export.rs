//! Exporting WAL files as namespaces and archive shards.
use super::*;

impl LiveTargetManager {
    pub(super) fn file(&self, identity: &LiveFileIdentity) -> io::Result<File> {
        if identity.bytes == 0
            || identity.block_size < 512
            || identity.block_size > 4096
            || !identity.block_size.is_power_of_two()
            || !identity
                .bytes
                .is_multiple_of(u64::from(identity.block_size))
            || !identity.path.is_absolute()
            || identity.path.canonicalize()? != identity.path
        {
            return Err(invalid("invalid WAL namespace geometry or path"));
        }
        if !self.fixture {
            check_path(&identity.path, false)?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&identity.path)?;
        let m = file.metadata()?;
        if !m.is_file()
            || m.nlink() != 1
            || m.dev() != identity.device
            || m.ino() != identity.inode
            || m.len() != identity.bytes
            || m.blocks().saturating_mul(512) < identity.bytes
        {
            return Err(invalid(
                "WAL backing file identity, size or allocation changed",
            ));
        }
        Ok(file)
    }

    /// Export `file` under its deterministic subsystem forever (until the file
    /// is retired). A sealed file may only be exported read-only: its sealed
    /// marker is durable before the public host and port reach the namespace.
    /// The namespace is not write-protected; readers open it read-only.
    pub fn export_permanent(
        &mut self,
        name: &super::live_storage::WalExportName,
        file: LiveFileIdentity,
        readonly: bool,
    ) -> io::Result<LiveTargetBinding> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        self.revoke_unpublished_file(&file.path)?;
        if let Some(export) = self
            .exports
            .iter()
            .find(|export| export.file.device == file.device && export.file.inode == file.inode)
        {
            if export.binding.uuid == name.uuid {
                return if readonly || !export.readonly {
                    Ok(export.binding.clone())
                } else {
                    Err(invalid("fenced WAL cannot be exported writable again"))
                };
            }
            return Err(invalid("WAL file already exported"));
        }
        // A durable seal marker means this path was fenced or retired: never
        // restore a writable capability.
        if !readonly && self.sealed_file(&file.path)?.is_some() {
            return Err(invalid("fenced WAL cannot be exported writable again"));
        }
        let result = self.export_named(&name.nqn, name.uuid, name.nsid, file, readonly);
        if let Err(error) = &result {
            self.quarantine(
                "export",
                format_args!("{} nsid {}", name.nqn, name.nsid),
                error,
            );
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }

    /// Export one file as one permanent namespace; the binding stays until the
    /// file is retired.
    pub(super) fn export_named(
        &mut self,
        nqn: &str,
        id: [u8; 16],
        nsid: u32,
        file: LiveFileIdentity,
        readonly: bool,
    ) -> io::Result<LiveTargetBinding> {
        // The pending teardown of an unpublished subsystem would remove the
        // new export with it.
        assert!(
            !self.unpublished.contains(nqn),
            "export into the unpublished subsystem {nqn}"
        );
        let pin = self.file(&file)?;
        let sub = PathBuf::from("subsystems").join(nqn);
        let sub_full = self.full(&sub)?;
        let sub_exists = fs::symlink_metadata(&sub_full).is_ok();
        let public_link = PathBuf::from("ports")
            .join(self.config.port_id.to_string())
            .join("subsystems")
            .join(nqn);
        let host_link = sub.join("allowed_hosts").join(&self.config.host_nqn);
        if !sub_exists {
            self.create_dir(&sub)?;
            self.put(&sub.join("attr_allow_any_host"), "0")?;
        }
        let binding = LiveTargetBinding {
            nqn: nqn.to_owned(),
            uuid: id,
            nsid,
            bytes: file.bytes,
            block_size: file.block_size,
            address: self.config.address.clone(),
            service: self.config.service,
            transport: self.config.transport,
            readonly,
            permanent: true,
        };
        let ns = sub.join(format!("namespaces/{nsid}"));
        self.create_dir(&ns)?;
        let path = file
            .path
            .to_str()
            .ok_or_else(|| invalid("WAL path is not UTF-8"))?;
        self.put(&ns.join("device_path"), path)?;
        self.put(&ns.join("device_uuid"), &uuid(id))?;
        self.put(&ns.join("buffered_io"), "1")?;
        // Recheck the path and the retained descriptor immediately before enable.
        drop(self.file(&file)?);
        let pinned = pin.metadata()?;
        if pinned.dev() != file.device || pinned.ino() != file.inode || pinned.len() != file.bytes {
            return Err(invalid("pinned WAL changed"));
        }
        self.put(&ns.join("enable"), "1")?;
        if readonly {
            // No later export of this file is writable.
            self.write_sealed(&file)?;
            self.sealed_directory.sync_all()?;
        }
        // Publish only after the namespace exists, so a client can never
        // connect to a subsystem with zero or partial namespaces.
        let host = PathBuf::from("hosts").join(&self.config.host_nqn);
        self.link_if_absent(&host_link, &host)?;
        self.link_if_absent(&public_link, &sub)?;
        self.exports.push(Export {
            binding: binding.clone(),
            file,
            readonly,
        });
        self.pins.insert((nqn.to_owned(), nsid), pin);
        self.stats.namespaces_exposed = self.stats.namespaces_exposed.saturating_add(1);
        Ok(binding)
    }

    /// Export one non-empty archive shard of sealed files: every namespace is
    /// created and enabled while no host or port reaches the subsystem, which
    /// `publish_archive_shard` then links once. The namespaces are not
    /// write-protected, as single-node does not protect its old files: the
    /// coordinator opens them read-only, and each file gets its sealed marker.
    pub fn export_archive_shard(
        &mut self,
        nqn: &str,
        items: &[(super::live_storage::WalExportName, LiveFileIdentity)],
    ) -> io::Result<Vec<LiveTargetBinding>> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        if items.is_empty() || items.len() > super::live_storage::FILES_PER_SUBSYSTEM as usize {
            return Err(invalid("archive shard namespace count is invalid"));
        }
        let result = self.export_archive_shard_inner(nqn, items);
        if let Err(error) = &result {
            self.quarantine("export archive shard", nqn, error);
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }

    /// Export one archive shard for staging ahead of reopen. Unlike
    /// `export_archive_shard`, an error does not quarantine the target:
    /// staging is best-effort and the next open falls back to the full build.
    pub fn export_archive_shard_staged(
        &mut self,
        nqn: &str,
        items: &[(super::live_storage::WalExportName, LiveFileIdentity)],
    ) -> io::Result<Vec<LiveTargetBinding>> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        if items.is_empty() || items.len() > super::live_storage::FILES_PER_SUBSYSTEM as usize {
            return Err(invalid("archive shard namespace count is invalid"));
        }
        self.export_archive_shard_inner(nqn, items)
    }

    pub(super) fn export_archive_shard_inner(
        &mut self,
        nqn: &str,
        items: &[(super::live_storage::WalExportName, LiveFileIdentity)],
    ) -> io::Result<Vec<LiveTargetBinding>> {
        let sub = PathBuf::from("subsystems").join(nqn);
        if fs::symlink_metadata(self.full(&sub)?).is_ok() {
            return Err(invalid("archive subsystem already exists"));
        }
        self.create_dir(&sub)?;
        self.put(&sub.join("attr_allow_any_host"), "0")?;
        let mut bindings = Vec::with_capacity(items.len());
        let mut files = Vec::with_capacity(items.len());
        let mut pins = Vec::with_capacity(items.len());
        for (name, file) in items {
            if name.nqn != nqn {
                return Err(invalid("archive namespace NQN differs from shard"));
            }
            // A sealed marker is an identity record: an existing marker must
            // name this exact file, and a replaced path is refused before any
            // namespace is created.
            if let Some(marker) = self.sealed_file(&file.path)?
                && marker != *file
            {
                return Err(invalid("sealed WAL marker identity differs"));
            }
            let pin = self.file(file)?;
            let ns = sub.join(format!("namespaces/{}", name.nsid));
            self.create_dir(&ns)?;
            let path = file
                .path
                .to_str()
                .ok_or_else(|| invalid("WAL path is not UTF-8"))?;
            self.put(&ns.join("device_path"), path)?;
            self.put(&ns.join("device_uuid"), &uuid(name.uuid))?;
            self.put(&ns.join("buffered_io"), "1")?;
            drop(self.file(file)?);
            let pinned = pin.metadata()?;
            if pinned.dev() != file.device
                || pinned.ino() != file.inode
                || pinned.len() != file.bytes
            {
                return Err(invalid("pinned WAL changed"));
            }
            self.put(&ns.join("enable"), "1")?;
            bindings.push(LiveTargetBinding {
                nqn: nqn.to_owned(),
                uuid: name.uuid,
                nsid: name.nsid,
                bytes: file.bytes,
                block_size: file.block_size,
                address: self.config.address.clone(),
                service: self.config.service,
                transport: self.config.transport,
                readonly: true,
                permanent: true,
            });
            files.push(file.clone());
            pins.push(((name.nqn.clone(), name.nsid), pin));
        }
        self.write_sealed_all(&files)?;
        self.sealed_directory.sync_all()?;
        for (binding, file) in bindings.iter().zip(files) {
            self.exports.push(Export {
                binding: binding.clone(),
                file,
                readonly: true,
            });
        }
        for (key, pin) in pins {
            self.pins.insert(key, pin);
        }
        self.stats.namespaces_exposed = self
            .stats
            .namespaces_exposed
            .saturating_add(bindings.len() as u64);
        Ok(bindings)
    }

    /// Verify an existing archive shard matches the intended items and return
    /// its bindings. Returns `Ok(None)` when the subsystem does not exist.
    /// A same-epoch retry after a partial sweep reuses the staged shard.
    pub fn reuse_archive_shard(
        &mut self,
        nqn: &str,
        items: &[(super::live_storage::WalExportName, LiveFileIdentity)],
    ) -> io::Result<Option<Vec<LiveTargetBinding>>> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        let sub = PathBuf::from("subsystems").join(nqn);
        if fs::symlink_metadata(self.full(&sub)?).is_err() {
            return Ok(None);
        }
        if items.is_empty() || items.len() > super::live_storage::FILES_PER_SUBSYSTEM as usize {
            return Err(invalid("archive shard namespace count is invalid"));
        }
        let ns_root = sub.join("namespaces");
        let entries = configfs_entries(&self.full(&ns_root)?)?;
        if entries.len() != items.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "archive shard namespace count differs",
            ));
        }
        let mut bindings = Vec::with_capacity(items.len());
        // One pass over the exports: a search of all of them for every item
        // made the reuse of a large archive quadratic.
        let exports: HashMap<u32, &Export> = self
            .exports
            .iter()
            .filter(|export| export.binding.nqn == nqn)
            .map(|export| (export.binding.nsid, export))
            .collect();
        let mut pin = (nqn.to_owned(), 0);
        for (name, file) in items {
            if name.nqn != nqn {
                return Err(invalid("archive namespace NQN differs from shard"));
            }
            let ns = ns_root.join(name.nsid.to_string());
            let ns_full = self.full(&ns)?;
            if fs::symlink_metadata(&ns_full).is_err() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "archive shard namespace is missing",
                ));
            }
            if attribute(&ns_full.join("device_uuid"))? != uuid(name.uuid)
                || attribute(&ns_full.join("device_path"))?
                    != file
                        .path
                        .to_str()
                        .ok_or_else(|| invalid("WAL path is not UTF-8"))?
                || optional_attribute(&ns_full.join("enable"))?.as_deref() != Some("1")
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "archive shard namespace identity differs",
                ));
            }
            let export = exports.get(&name.nsid).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "archive shard export is missing",
                )
            })?;
            pin.1 = name.nsid;
            if !export.readonly
                || export.binding.uuid != name.uuid
                || export.file != *file
                || !self.pins.contains_key(&pin)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "archive shard export differs",
                ));
            }
            bindings.push(export.binding.clone());
        }
        Ok(Some(bindings))
    }

    /// Publish one fully staged archive shard: add the public host and port
    /// links once.
    pub fn publish_archive_shard(&mut self, nqn: &str) -> io::Result<()> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        let sub = PathBuf::from("subsystems").join(nqn);
        if fs::symlink_metadata(self.full(&sub)?).is_err() {
            return Err(invalid("archive subsystem is not staged"));
        }
        let host = PathBuf::from("hosts").join(&self.config.host_nqn);
        let host_link = sub.join("allowed_hosts").join(&self.config.host_nqn);
        let public_link = PathBuf::from("ports")
            .join(self.config.port_id.to_string())
            .join("subsystems")
            .join(nqn);
        // A staged shard was unpublished: its exports are live from here on.
        self.unpublished.remove(nqn);
        let result = (|| {
            self.link_if_absent(&host_link, &host)?;
            self.link_if_absent(&public_link, &sub)
        })();
        if let Err(error) = &result {
            self.quarantine("publish archive shard", nqn, error);
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }

    /// Delete an empty archive shard subsystem and its links. The coordinator
    /// disconnects the shard controller before calling this.
    pub fn delete_archive_shard(&mut self, nqn: &str) -> io::Result<()> {
        if self.poisoned.is_some() {
            return Err(invalid("target manager is quarantined"));
        }
        if self.exports.iter().any(|export| export.binding.nqn == nqn) {
            return Err(invalid("archive shard still has exports"));
        }
        let sub = PathBuf::from("subsystems").join(nqn);
        let result = (|| {
            for port in [self.config.port_id, self.config.commissioning_port_id] {
                self.remove_link_if_present(
                    &PathBuf::from("ports")
                        .join(port.to_string())
                        .join("subsystems")
                        .join(nqn),
                )?;
            }
            let allowed = sub.join("allowed_hosts");
            if let Ok(entries) = fs::read_dir(self.full(&allowed)?) {
                let names: Vec<_> = entries
                    .filter_map(Result::ok)
                    .map(|entry| entry.file_name())
                    .collect();
                for name in names {
                    self.remove_link(&allowed.join(name))?;
                }
            }
            if fs::symlink_metadata(self.full(&sub)?).is_ok() {
                self.remove_dir(&sub)?;
            }
            Ok(())
        })();
        if let Err(error) = &result {
            self.quarantine("delete archive shard", nqn, error);
            self.stats.errors = self.stats.errors.saturating_add(1);
        }
        result
    }
}
