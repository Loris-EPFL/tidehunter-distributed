//! Connecting the grants an owner has at open, so that no read pays for them.
//! No file slot is attached before a member pins its file.

use super::*;

impl LiveReadCache {
    /// Warm connected grant skeletons for the current generation's exported
    /// WAL files: controller and namespace are opened, but no slot is marked
    /// ready until a real member pins its file, so no read can run unpinned.
    /// Called only at lane start, off the read admission path.
    pub(crate) fn prefetch_current_grants(
        &mut self,
        client: &mut Client,
        authority: u64,
        // Of each controller connect and each namespace: the whole prefetch
        // grows with the files.
        timeout: Duration,
    ) {
        let Some((_, info, count)) = client.live_exports.as_ref() else {
            return;
        };
        let info = info.clone();
        let count = *count;
        let files = FILES_PER_SUBSYSTEM;
        let file_bytes = client.expected.wal_file_bytes;
        let partition = client.expected.partition;
        let database = client.expected.inventory.database;
        let geometry = match client.live_config.as_ref() {
            Some(config) => config.queue_geometry,
            None => return,
        };
        for file in 0..count {
            let subsystem = file / files;
            if let Some(index) = self.find_grant_key(authority, partition, subsystem) {
                // Pre-open every exported namespace of the current generation
                // in the cached lease, not only the first namespace that
                // connected the controller.
                let Some(lease) = self.grants[index].lease.clone() else {
                    continue;
                };
                let name = wal_export_name(files, database, partition, authority, file);
                let opened = lease.namespace(
                    name.nsid,
                    name.uuid,
                    LiveNamespaceAccess::ReadShared,
                    Instant::now() + timeout,
                );
                // A target that stops showing namespaces would cost a timeout
                // for every remaining file.
                if opened.is_err_and(|error| error.kind() == std::io::ErrorKind::TimedOut) {
                    break;
                }
                continue;
            }
            if self.grants.len() >= self.grant_capacity {
                break;
            }
            let name = wal_export_name(files, database, partition, authority, file);
            let target = LiveConnectTarget {
                nqn: name.nqn,
                uuid: name.uuid,
                nsid: name.nsid,
                bytes: file_bytes,
                block_size: 4096,
                address: info.address.clone(),
                service: info.service,
                transport: info.transport,
                geometry,
            };
            let scope = GrantScope {
                generation: authority,
                partition,
                subsystem,
                files_per_subsystem: files,
                file_bytes,
                slots: vec![None; files as usize],
                archive_slots: None,
            };
            let id = self.next_grant;
            match self.connect_scope(
                client,
                authority,
                target,
                scope,
                id,
                LiveNamespaceAccess::ReadShared,
                Instant::now() + timeout,
                false,
                false,
                false,
            ) {
                Ok(grant) => {
                    self.next_grant += 1;
                    self.push_grant(grant);
                }
                Err(_) => break,
            }
        }
    }

    /// Warm one connected grant skeleton per archive shard: the controller and
    /// every namespace of the shard are opened, but no slot is marked ready
    /// until a real member pins its file, so no read can run unpinned. Called
    /// only at lane start, off the read admission path.
    pub(crate) fn prefetch_archive_grants(
        &mut self,
        client: &mut Client,
        authority: u64,
        // As in `prefetch_current_grants`.
        timeout: Duration,
    ) -> Result<(), TcpError> {
        let Some(archive) = client.live_archive(authority) else {
            return Ok(());
        };
        self.archive_lookup.clear();
        for (&(generation, file), entry) in archive.entries() {
            self.archive_lookup.insert(
                (generation, file),
                ArchiveSlot {
                    shard: entry.shard,
                    slot_index: u64::from(entry.nsid.saturating_sub(1)),
                },
            );
        }
        if local_fixture::is_local(client) {
            // Local-file fixtures have no kernel controller; the first read
            // registers the pinned file path and connects the archive shard
            // grant.
            return Ok(());
        }
        let shards: Vec<LiveArchiveShard> = archive.shards().cloned().collect();
        let partition = client.expected.partition;
        let file_bytes = client.expected.wal_file_bytes;
        let files = FILES_PER_SUBSYSTEM;
        for shard in shards {
            let entries: Vec<LiveArchiveEntry> = archive
                .entries_for_shard(shard.shard)
                .into_iter()
                .cloned()
                .collect();
            let Some(first) = entries.first() else {
                continue;
            };
            if self
                .find_grant_key(ARCHIVE_GENERATION, partition, u64::from(shard.shard))
                .is_some()
            {
                continue;
            }
            if self.grants.len() >= self.grant_capacity {
                return Err(TcpError::new(
                    "live read grant capacity cannot hold every archive shard",
                ));
            }
            let slot_map = archive.slot_map(shard.shard);
            let target = LiveConnectTarget {
                nqn: shard.nqn.clone(),
                uuid: first.uuid,
                nsid: first.nsid,
                bytes: first.bytes,
                block_size: 4096,
                address: shard.address.clone(),
                service: shard.service,
                transport: shard.transport,
                geometry: shard.geometry,
            };
            let scope = GrantScope {
                generation: ARCHIVE_GENERATION,
                partition,
                subsystem: u64::from(shard.shard),
                files_per_subsystem: files,
                file_bytes,
                slots: vec![None; files as usize],
                archive_slots: Some(slot_map),
            };
            let id = self.next_grant;
            let grant = match self.connect_scope(
                client,
                authority,
                target,
                scope,
                id,
                LiveNamespaceAccess::ReadShared,
                Instant::now() + timeout,
                false,
                false,
                true,
            ) {
                Ok(grant) => grant,
                Err(ConnectError::PoolFull(error)) => {
                    return Err(TcpError::with_kind(
                        std::io::ErrorKind::TimedOut,
                        format!("archive shard controller pool full: {error}"),
                    ));
                }
                Err(ConnectError::BudgetExhausted(error)) => {
                    return Err(TcpError::with_kind(error.kind(), error.to_string()));
                }
                Err(ConnectError::Failed(error)) => return Err(error),
            };
            self.next_grant += 1;
            if let Some(lease) = grant.lease.clone() {
                for entry in &entries {
                    lease
                        .namespace(
                            entry.nsid,
                            entry.uuid,
                            LiveNamespaceAccess::ReadShared,
                            Instant::now() + timeout,
                        )
                        .map_err(|error| {
                            if error.kind() == std::io::ErrorKind::TimedOut {
                                TcpError::with_kind(error.kind(), error.to_string())
                            } else {
                                super::namespace_open_error(error)
                            }
                        })?;
                }
            }
            self.push_grant(grant);
        }
        Ok(())
    }
}
