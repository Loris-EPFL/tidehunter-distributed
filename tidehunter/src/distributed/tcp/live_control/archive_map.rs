//! The archive map of one owner: opened once per authority, paged, validated
//! against the deterministic archive names, and shared by its sessions. Also the
//! archive retirement requests.

use super::*;
use crate::distributed::tcp::live_wire::LiveArchiveReady;

/// One archive namespace resolved from the immutable open snapshot.
#[derive(Clone, Debug)]
pub(crate) struct ClientArchiveBinding {
    pub(crate) nqn: String,
    pub(crate) uuid: [u8; 16],
    pub(crate) nsid: u32,
    pub(crate) shard: u32,
    pub(crate) geometry: crate::distributed::nvmeof::LiveQueueGeometry,
    pub(crate) address: String,
    pub(crate) service: u16,
    pub(crate) transport: crate::distributed::nvmeof::NvmeofTransport,
    pub(crate) bytes: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct ClientLiveArchive {
    pub(super) epoch: u64,
    pub(super) map_revision: u64,
    pub(super) shards: BTreeMap<u32, LiveArchiveShard>,
    pub(super) entries: BTreeMap<(u64, u64), LiveArchiveEntry>,
    #[cfg(test)]
    pub(super) pages: usize,
}

impl ClientLiveArchive {
    pub(crate) fn resolve(&self, generation: u64, file: u64) -> Option<ClientArchiveBinding> {
        let entry = self.entries.get(&(generation, file))?;
        let shard = self.shards.get(&entry.shard)?;
        Some(ClientArchiveBinding {
            nqn: shard.nqn.clone(),
            uuid: entry.uuid,
            nsid: entry.nsid,
            shard: entry.shard,
            geometry: shard.geometry,
            address: shard.address.clone(),
            service: shard.service,
            transport: shard.transport,
            bytes: entry.bytes,
        })
    }
    /// `(generation, file_index) -> slot index` for every entry of `shard`.
    pub(crate) fn slot_map(&self, shard: u32) -> BTreeMap<(u64, u64), u64> {
        self.entries
            .iter()
            .filter(|(_, entry)| entry.shard == shard)
            .map(|(&(generation, file), entry)| {
                ((generation, file), u64::from(entry.nsid.saturating_sub(1)))
            })
            .collect()
    }
    pub(crate) fn shards(&self) -> impl Iterator<Item = &LiveArchiveShard> {
        self.shards.values()
    }
    pub(crate) fn entries_for_shard(&self, shard: u32) -> Vec<&LiveArchiveEntry> {
        self.entries
            .values()
            .filter(|entry| entry.shard == shard)
            .collect()
    }
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&(u64, u64), &LiveArchiveEntry)> {
        self.entries.iter()
    }
    pub(crate) fn map_revision(&self) -> u64 {
        self.map_revision
    }
}

impl Client {
    pub(crate) fn live_archive(&self, epoch: u64) -> Option<&ClientLiveArchive> {
        self.live_archive
            .as_deref()
            .filter(|archive| archive.epoch == epoch)
    }

    /// The archive map this session holds, for another session of its owner.
    pub(crate) fn shared_live_archive(&self) -> Option<Arc<ClientLiveArchive>> {
        self.live_archive.clone()
    }

    /// Take the map another session of this owner read for this open, so that
    /// this one does not page it again.
    pub(crate) fn share_live_archive(&mut self, archive: Arc<ClientLiveArchive>) {
        self.live_archive = Some(archive);
    }

    /// The transport, address and port of the owner's live exports.
    pub(crate) fn live_fabric(
        &self,
    ) -> Option<(crate::distributed::nvmeof::NvmeofTransport, String, u16)> {
        self.live_exports
            .as_ref()
            .map(|(_, info, _)| (info.transport, info.address.clone(), info.service))
    }
    pub(crate) fn retire_archive_files(
        &mut self,
        epoch: u64,
        request_id: u64,
        victims: Vec<super::live_wire::ArchiveRetirementVictim>,
        proofs: Vec<crate::distributed::storage::RetireProof>,
    ) -> Result<super::live_wire::RetireArchiveFilesAccepted, TcpError> {
        let response = self.request(Request::RetireArchiveFiles {
            epoch,
            request_id,
            victims,
            proofs,
        })?;
        let Response::RetireArchiveFilesAccepted(accepted) = response else {
            return self.wrong_variant(
                "RetireArchiveFiles",
                &response,
                "RetireArchiveFilesAccepted",
            );
        };
        Ok(accepted)
    }
    pub(crate) fn live_archive_retirement_status(
        &mut self,
        epoch: u64,
        include_carryover: bool,
        after_status_revision: Option<u64>,
        after_retired: Option<(u64, u64)>,
        limit: u16,
    ) -> Result<super::live_wire::LiveArchiveRetirementStatusReply, TcpError> {
        let response = self.request(Request::LiveArchiveRetirementStatus {
            epoch,
            include_carryover,
            after_status_revision,
            after_retired,
            limit,
        })?;
        let Response::LiveArchiveRetirementStatus(status) = response else {
            return self.wrong_variant(
                "LiveArchiveRetirementStatus",
                &response,
                "LiveArchiveRetirementStatus",
            );
        };
        Ok(status)
    }
    #[allow(
        clippy::too_many_arguments,
        reason = "the wait request carries the status cursor and the revision wait bound"
    )]
    pub(crate) fn wait_live_archive_retirement_status(
        &mut self,
        epoch: u64,
        include_carryover: bool,
        after_status_revision: Option<u64>,
        after_retired: Option<(u64, u64)>,
        limit: u16,
        wait_after_revision: u64,
        max_wait_ms: u32,
    ) -> Result<super::live_wire::LiveArchiveRetirementStatusReply, TcpError> {
        let response = self.request(Request::WaitLiveArchiveRetirementStatus {
            epoch,
            include_carryover,
            after_status_revision,
            after_retired,
            limit,
            wait_after_revision,
            max_wait_ms,
        })?;
        let Response::LiveArchiveRetirementStatus(status) = response else {
            return self.wrong_variant(
                "WaitLiveArchiveRetirementStatus",
                &response,
                "LiveArchiveRetirementStatus",
            );
        };
        Ok(status)
    }
    pub(crate) fn ack_archive_retirement(
        &mut self,
        epoch: u64,
        request_id: u64,
        identities: Vec<(u64, u64)>,
        map_revision: u64,
    ) -> Result<super::live_wire::ArchiveRetirementAcked, TcpError> {
        let response = self.request(Request::AckArchiveRetirement {
            epoch,
            request_id,
            identities,
            map_revision,
        })?;
        let Response::ArchiveRetirementAcked(acked) = response else {
            return self.wrong_variant("AckArchiveRetirement", &response, "ArchiveRetirementAcked");
        };
        Ok(acked)
    }
    pub(crate) fn delete_archive_shard(
        &mut self,
        epoch: u64,
        shard: u32,
        request_id: u64,
    ) -> Result<super::live_wire::ArchiveShardDeleted, TcpError> {
        let response = self.request(Request::DeleteArchiveShard {
            epoch,
            shard,
            request_id,
        })?;
        let Response::ArchiveShardDeleted(deleted) = response else {
            return self.wrong_variant("DeleteArchiveShard", &response, "ArchiveShardDeleted");
        };
        Ok(deleted)
    }

    pub(crate) fn set_archive_plan(
        &mut self,
        plan: crate::distributed::tcp::live_archive::ArchiveOpenPlan,
    ) {
        // Every connect of this open, writes included, uses the planned depth.
        if let Some(config) = &mut self.live_config {
            config.queue_geometry = plan.write_geometry;
        }
        self.archive_plan = Some(plan);
    }
    pub(crate) fn has_archive_plan(&self) -> bool {
        self.archive_plan.is_some()
    }
    /// Open the owner's single archive barrier for `epoch`, page the immutable
    /// snapshot and validate every shard and entry against the deterministic
    /// archive naming. The plan comes from the fence prepare reports.
    pub(crate) fn open_live_archive(&mut self, epoch: u64) -> Result<(), TcpError> {
        let Some(plan) = self.archive_plan else {
            return Err(TcpError::new("archive open plan is missing"));
        };
        let response = self.request(Request::OpenLiveArchive {
            epoch,
            geometry: plan.geometry,
            archive_shards: plan.archive_shards,
            write_geometry: plan.write_geometry,
        })?;
        let Response::LiveArchiveReady(ready) = response else {
            return self.wrong_variant("OpenLiveArchive", &response, "LiveArchiveReady");
        };
        let shards = self.check_archive_ready(epoch, plan, &ready)?;
        let archive = self.page_archive_map(epoch, &ready, shards)?;
        self.live_archive = Some(Arc::new(archive));
        Ok(())
    }

    /// The shards of the barrier's answer, checked against the plan and the
    /// archive naming.
    fn check_archive_ready(
        &mut self,
        epoch: u64,
        plan: crate::distributed::tcp::live_archive::ArchiveOpenPlan,
        ready: &LiveArchiveReady,
    ) -> Result<BTreeMap<u32, LiveArchiveShard>, TcpError> {
        if ready.epoch != epoch || ready.map_revision == 0 {
            return self.wrong_response(
                "OpenLiveArchive",
                format_args!("epoch={} revision={}", ready.epoch, ready.map_revision),
            );
        }
        let database = self.expected.inventory.database;
        let partition = self.expected.partition;
        let mut shards = BTreeMap::new();
        for shard in &ready.archive_shards {
            let expected_nqn = archive_shard_nqn(database, partition, epoch, shard.shard);
            if shard.nqn != expected_nqn
                || shard.address.parse::<std::net::IpAddr>().is_err()
                || shard.service == 0
                || shard.allocated_namespaces == 0
                || shard.allocated_namespaces > 1024
                || shard.live_namespaces > shard.allocated_namespaces
                || shard.geometry != plan.geometry
                || shard.state != ArchiveShardState::Active
                || shards.insert(shard.shard, shard.clone()).is_some()
            {
                return self.wrong_response(
                    "OpenLiveArchive",
                    format_args!("invalid or duplicate archive shard"),
                );
            }
        }
        if shards.len() as u32 != plan.archive_shards {
            return self.wrong_response(
                "OpenLiveArchive",
                format_args!(
                    "archive shards={} expected={}",
                    shards.len(),
                    plan.archive_shards
                ),
            );
        }
        Ok(shards)
    }

    /// The map of the barrier's snapshot, read page by page and checked entry
    /// by entry.
    fn page_archive_map(
        &mut self,
        epoch: u64,
        ready: &LiveArchiveReady,
        shards: BTreeMap<u32, LiveArchiveShard>,
    ) -> Result<ClientLiveArchive, TcpError> {
        let database = self.expected.inventory.database;
        let partition = self.expected.partition;
        let mut entries = BTreeMap::new();
        let mut after = None;
        let mut pages = 0usize;
        // Every non-final page carries at least one entry, so a snapshot of
        // `entry_count` entries needs at most `entry_count + 1` pages.
        let max_pages = ready.entry_count.saturating_add(1);
        loop {
            pages += 1;
            if pages as u64 > max_pages {
                return self.wrong_response(
                    "LiveArchiveMapPage",
                    format_args!("archive snapshot has too many pages"),
                );
            }
            let response = self.request(Request::LiveArchiveMapPage {
                epoch,
                map_revision: ready.map_revision,
                after,
                limit: 256,
            })?;
            let Response::LiveArchiveMap(page) = response else {
                return self.wrong_variant("LiveArchiveMapPage", &response, "LiveArchiveMap");
            };
            if page.epoch != epoch || page.map_revision != ready.map_revision {
                return self.wrong_response(
                    "LiveArchiveMapPage",
                    format_args!("epoch={} revision={}", page.epoch, page.map_revision),
                );
            }
            if page.shards != ready.archive_shards {
                return self.wrong_response(
                    "LiveArchiveMapPage",
                    format_args!("page shard metadata differs from the ready barrier"),
                );
            }
            if page.entries.len() > 256 {
                return self.wrong_response(
                    "LiveArchiveMapPage",
                    format_args!("page exceeds the requested limit"),
                );
            }
            if page.entries.is_empty() && page.next.is_some() {
                return self.wrong_response(
                    "LiveArchiveMapPage",
                    format_args!("empty page carries a next cursor"),
                );
            }
            let mut last_key = None;
            for entry in page.entries {
                let Some(shard) = shards.get(&entry.shard) else {
                    return self.wrong_response(
                        "LiveArchiveMapPage",
                        format_args!("entry references unknown shard {}", entry.shard),
                    );
                };
                let Some(slot) = entry.nsid.checked_sub(1) else {
                    return self.wrong_response(
                        "LiveArchiveMapPage",
                        format_args!("archive entry has nsid 0"),
                    );
                };
                let name = archive_export_name(
                    database,
                    partition,
                    epoch,
                    entry.shard,
                    u64::from(slot),
                    entry.generation,
                    entry.file_index,
                );
                let key = (entry.generation, entry.file_index);
                if entry.nsid > 1024
                    || entry.nsid > shard.allocated_namespaces
                    || entry.archive_nqn != shard.nqn
                    || entry.archive_nqn != name.nqn
                    || entry.uuid != name.uuid
                    || entry.uuid == [0; 16]
                    || entry.bytes != self.expected.wal_file_bytes
                    || !entry.readonly
                    || after.is_some_and(|previous| key <= previous)
                    || last_key.is_some_and(|previous| key <= previous)
                    || entries.insert(key, entry).is_some()
                {
                    return self.wrong_response(
                        "LiveArchiveMapPage",
                        format_args!("invalid or duplicate archive entry"),
                    );
                }
                last_key = Some(key);
            }
            match page.next {
                None => break,
                Some(next) if last_key != Some(next) => {
                    return self.wrong_response(
                        "LiveArchiveMapPage",
                        format_args!("archive map cursor is not the last page entry"),
                    );
                }
                Some(next) if after.is_some_and(|previous| next <= previous) => {
                    return self.wrong_response(
                        "LiveArchiveMapPage",
                        format_args!("archive map cursor did not advance"),
                    );
                }
                Some(next) => after = Some(next),
            }
        }
        if entries.len() as u64 != ready.entry_count {
            return self.wrong_response(
                "LiveArchiveMapPage",
                format_args!(
                    "archive entries={} expected={}",
                    entries.len(),
                    ready.entry_count
                ),
            );
        }
        Ok(ClientLiveArchive {
            epoch,
            map_revision: ready.map_revision,
            shards,
            entries,
            #[cfg(test)]
            pages,
        })
    }
}
