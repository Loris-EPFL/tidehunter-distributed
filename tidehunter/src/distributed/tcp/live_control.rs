//! Authenticated, metadata-only control for direct live WAL access.

use super::*;
use crate::distributed::nvmeof::live_storage::{
    LiveCommitWitness, LiveTargetBinding, LiveWalSegment, archive_export_name, archive_shard_nqn,
};
use crate::distributed::tcp::live_wire::{ArchiveShardState, LiveArchiveEntry, LiveArchiveShard};
use std::collections::BTreeMap;

pub struct LiveRecoveryEntry {
    pub receipt: DurableBatch,
    pub segment: LiveWalSegment,
    pub binding: LiveTargetBinding,
    pub offset: u64,
    pub len: u64,
}

pub struct LiveRecoveryPage {
    pub entries: Vec<LiveRecoveryEntry>,
    pub next: Option<usize>,
    pub epoch_pin_token: [u8; 16],
}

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
    epoch: u64,
    map_revision: u64,
    shards: BTreeMap<u32, LiveArchiveShard>,
    entries: BTreeMap<(u64, u64), LiveArchiveEntry>,
    #[cfg(test)]
    pages: usize,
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
    #[cfg(test)]
    pub(crate) fn page_count(&self) -> usize {
        self.pages
    }
    #[cfg(test)]
    pub(crate) fn entry_count(&self) -> usize {
        self.entries.len()
    }
    #[cfg(test)]
    pub(crate) fn shard_count(&self) -> usize {
        self.shards.len()
    }
    pub(crate) fn map_revision(&self) -> u64 {
        self.map_revision
    }
    #[cfg(test)]
    pub(crate) fn for_test(
        epoch: u64,
        shards: BTreeMap<u32, LiveArchiveShard>,
        entries: BTreeMap<(u64, u64), LiveArchiveEntry>,
    ) -> Self {
        Self {
            epoch,
            map_revision: 1,
            shards,
            entries,
            pages: 1,
        }
    }
}

impl Client {
    pub(crate) fn live_archive(&self, epoch: u64) -> Option<&ClientLiveArchive> {
        self.live_archive
            .as_ref()
            .filter(|archive| archive.epoch == epoch)
    }
    pub(crate) fn live_transport(&self) -> Option<crate::distributed::nvmeof::NvmeofTransport> {
        self.live_exports
            .as_ref()
            .map(|(_, info, _)| info.transport)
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
    #[cfg(test)]
    pub(crate) fn set_live_archive_for_test(&mut self, archive: ClientLiveArchive) {
        self.live_archive = Some(archive);
    }
    pub(crate) fn set_archive_plan(
        &mut self,
        plan: crate::distributed::tcp::live_archive::ArchiveOpenPlan,
    ) {
        self.archive_plan = Some(plan);
    }
    pub(crate) fn has_archive_plan(&self) -> bool {
        self.archive_plan.is_some()
    }
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn is_local_live_fixture(&self) -> bool {
        self.live_write_local_fixture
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
            archive_paths: plan.archive_paths,
        })?;
        let Response::LiveArchiveReady(ready) = response else {
            return self.wrong_variant("OpenLiveArchive", &response, "LiveArchiveReady");
        };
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
                || shard.paths != plan.archive_paths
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
        self.live_archive = Some(ClientLiveArchive {
            epoch,
            map_revision: ready.map_revision,
            shards,
            entries,
            #[cfg(test)]
            pages,
        });
        Ok(())
    }
    /// Runs on the live lane owner after its CQEs and grant leases retire.
    pub(crate) fn drain_poisoned_live_pool(&self) -> Result<(), TcpError> {
        if let Some(pool) = &self.live_pool {
            pool.drain_idle(Instant::now() + self.timeout)
                .map_err(TcpError::component)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn live_config_for_test(&self) -> Option<LiveClientConfig> {
        self.live_config.clone()
    }

    pub(crate) fn open_live_exports(&mut self, authority_epoch: u64) -> Result<(), TcpError> {
        use super::super::nvmeof::live_metrics::LiveTimingStage;
        let started = Instant::now();
        if let Some(counters) = &self.live_counters {
            counters.record_metadata_request();
        }
        let response = self.request(Request::OpenLiveExports { authority_epoch });
        if let Some(counters) = &self.live_counters {
            counters.record_timing(
                LiveTimingStage::Control,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                1,
            );
        }
        let response = response?;
        let Response::LiveExports(info) = response else {
            return self.wrong_variant("OpenLiveExports", &response, "LiveExports");
        };
        if self.live_config.is_none() {
            self.broken = true;
            return Err(TcpError::new("live NVMe is not configured"));
        }
        if info.wal_file_bytes != self.expected.wal_file_bytes {
            self.broken = true;
            return Err(TcpError::new(
                "live WAL file size differs between owner and coordinator",
            ));
        }
        if info.block_size != 4096
            || info.service == 0
            || info.address.parse::<std::net::IpAddr>().is_err()
        {
            return self.wrong_response("OpenLiveExports", format_args!("block_size={} (expected 4096), service={} (expected nonzero), address={} (expected IP address)", info.block_size, info.service, info.address));
        }
        let count = info.exported_files;
        self.live_exports = Some((authority_epoch, info, count));
        Ok(())
    }

    /// Validate extent authority and geometry. The caller must compare `tier`
    /// with its required write policy before issuing any namespace write.
    pub fn lease_live_extent(&mut self, epoch: u64) -> Result<LiveLeased, TcpError> {
        match self.request(Request::LeaseLiveExtent { epoch })? {
            Response::LiveLeased(leased) if self.valid_live_extent(&leased, epoch) => Ok(leased),
            response => self.wrong_variant(
                "LeaseLiveExtent",
                &response,
                "LiveLeased with valid extent authority and geometry",
            ),
        }
    }

    /// The deadline follows `Request::timeout`, as the owner's does: a
    /// prelease may create the next file's export, a lifecycle operation.
    pub(crate) fn submit_prelease_live_extent(
        &mut self,
        epoch: u64,
        after: [u8; 16],
    ) -> Result<bool, TcpError> {
        let request = Request::PreleaseLiveExtent { epoch, after };
        self.submit_control(&request, Instant::now() + request.timeout(self.timeout))
    }

    pub(crate) fn take_prelease_live_extent(
        &mut self,
        epoch: u64,
    ) -> Option<Result<LiveLeased, TcpError>> {
        self.take_control().map(|response| match response? {
            Response::LiveLeased(leased) if self.valid_live_extent(&leased, epoch) => Ok(leased),
            response => self.wrong_variant(
                "PreleaseLiveExtent",
                &response,
                "LiveLeased with valid extent authority and geometry",
            ),
        })
    }

    pub(super) fn valid_live_extent(&self, leased: &LiveLeased, epoch: u64) -> bool {
        let extent = &leased.extent;
        let fragment = self.expected.fragment_bytes;
        self.valid_live_segment(&extent.segment, &leased.binding, epoch, extent.start)
            && (self.live_config.is_none() || {
                let name = super::super::nvmeof::live_storage::wal_export_name(
                    super::super::nvmeof::live_storage::FILES_PER_SUBSYSTEM,
                    extent.segment.database,
                    extent.segment.partition,
                    epoch,
                    extent.segment.file_index,
                );
                leased.binding.permanent
                    && leased.binding.nqn == name.nqn
                    && leased.binding.nsid == name.nsid
                    && leased.binding.uuid == name.uuid
            })
            && extent.token != [0; 16]
            && !leased.binding.readonly
            && extent.segment.block_size == 4096
            && extent.start.is_multiple_of(4096)
            && extent.end.is_multiple_of(4096)
            && extent.end > extent.start
            && extent.end - extent.start < 1 << 30
            && fragment != 0
            && extent.end - extent.start == fragment - extent.start % fragment
            && (extent.start % extent.segment.bytes)
                .checked_add(extent.end - extent.start)
                .is_some_and(|end| end <= extent.segment.bytes)
    }

    /// Return the cumulative adoption proof and, when requested, the next lease
    /// with its frozen tier. Policy comparison belongs to the coordinator.
    pub fn adopt_live_extent(
        &mut self,
        epoch: u64,
        token: [u8; 16],
        through: u64,
        close: bool,
        lease_next: bool,
    ) -> Result<LiveAdopted, TcpError> {
        self.adopt_live_extent_witnessed(epoch, token, through, close, lease_next, None)
    }

    /// `adopt_live_extent` with the coordinator's committed-prefix witness, so
    /// the owner adopts and verifies only the committed prefix.
    pub(crate) fn adopt_live_extent_witnessed(
        &mut self,
        epoch: u64,
        token: [u8; 16],
        through: u64,
        close: bool,
        lease_next: bool,
        witness: Option<LiveCommitWitness>,
    ) -> Result<LiveAdopted, TcpError> {
        let response = self.request(Request::AdoptLiveExtent {
            epoch,
            token,
            through,
            close,
            lease_next,
            witness,
        })?;
        self.validate_live_adoption(response, epoch, token, through, close, lease_next, false)
    }

    /// The write-resume probe of one extent's frontier.
    ///
    /// A probe asks for `through` at or below the extent's adopted end, so the
    /// owner may answer from memory. When the extent being probed is closing,
    /// the answer can be the summary of a close the owner already applied whose
    /// reply died with the old session: that is the rollover completing, not a
    /// reply that disagrees with the request. The caller checks the frontier it
    /// can retire against its own written end; this exchange only proves the
    /// reply names the requested grant.
    pub(crate) fn probe_live_extent(
        &mut self,
        epoch: u64,
        token: [u8; 16],
        through: u64,
    ) -> Result<LiveAdopted, TcpError> {
        let response = self.request(Request::AdoptLiveExtent {
            epoch,
            token,
            through,
            close: false,
            lease_next: false,
            witness: None,
        })?;
        self.validate_live_adoption(response, epoch, token, through, false, false, true)
    }

    pub(crate) fn submit_adopt_live_extent(
        &mut self,
        epoch: u64,
        token: [u8; 16],
        through: u64,
        close: bool,
        lease_next: bool,
        witness: Option<LiveCommitWitness>,
    ) -> Result<bool, TcpError> {
        let request = Request::AdoptLiveExtent {
            epoch,
            token,
            through,
            close,
            lease_next,
            witness,
        };
        self.submit_control(&request, Instant::now() + request.timeout(self.timeout))
    }

    pub(crate) fn take_adopt_live_extent(
        &mut self,
        epoch: u64,
        token: [u8; 16],
        through: u64,
        close: bool,
        lease_next: bool,
    ) -> Option<Result<LiveAdopted, TcpError>> {
        self.take_control().map(|response| {
            self.validate_live_adoption(response?, epoch, token, through, close, lease_next, false)
        })
    }

    /// `allow_closed` admits a closed summary for a request that did not ask to
    /// close: only the write-resume probe of a closing extent passes it, and
    /// that caller then requires the closed frontier to equal its own written
    /// end before the extent is retired.
    #[allow(
        clippy::too_many_arguments,
        reason = "the check mirrors the five request fields plus the caller's policy, so a wrapper would copy them"
    )]
    fn validate_live_adoption(
        &mut self,
        response: Response,
        epoch: u64,
        token: [u8; 16],
        through: u64,
        close: bool,
        lease_next: bool,
        allow_closed: bool,
    ) -> Result<LiveAdopted, TcpError> {
        match response {
            Response::LiveAdopted(reply)
                if reply.adoption.token == token
                    && reply.adoption.adopted_end >= through
                    && reply.adoption.adopted_end.is_multiple_of(8)
                    && (!close || reply.adoption.adopted_end == through)
                    && (reply.adoption.closed == close || (allow_closed && reply.adoption.closed))
                    && reply.next.is_some() == lease_next
                    && (!lease_next || close)
                    && reply
                        .next
                        .as_ref()
                        .is_none_or(|next| self.valid_live_extent(next, epoch)) =>
            {
                Ok(reply)
            }
            response => self.wrong_variant("AdoptLiveExtent", &response, "LiveAdopted with matching token, aligned adopted frontier, close state and next lease"),
        }
    }

    /// Release a live grant only after the caller has retired all associated I/O.
    pub fn release_live_epoch_pin(&mut self, epoch: u64, token: [u8; 16]) -> Result<(), TcpError> {
        match self.request(Request::ReleaseLiveEpochPin { epoch, token })? {
            Response::NvmeofEpochReleased => Ok(()),
            response => self.wrong_variant("ReleaseLiveEpochPin", &response, "NvmeofEpochReleased"),
        }
    }

    fn invalid_live_metadata<T>(
        &mut self,
        epoch: u64,
        token: Option<[u8; 16]>,
    ) -> Result<T, TcpError> {
        let cleanup = match token {
            Some(token) if token != [0; 16] => self.release_live_epoch_pin(epoch, token),
            _ => Err(TcpError::new(
                "live grant token unavailable; owner may retain a quarantined pin",
            )),
        };
        self.broken = true;
        match cleanup {
            Ok(()) => Err(TcpError::new(
                "invalid authenticated live metadata response; grant released",
            )),
            Err(error) => Err(TcpError::new(format!(
                "invalid authenticated live metadata response; grant cleanup failed or outcome unknown: {error}"
            ))),
        }
    }

    fn invalid_live_response<T>(&mut self, epoch: u64, response: Response) -> Result<T, TcpError> {
        let token = match response {
            Response::LiveRecords(locations) => Some(locations.epoch_pin_token),
            Response::LiveRecovery(page) => Some(page.epoch_pin_token),
            _ => None,
        };
        self.invalid_live_metadata(epoch, token)
    }

    pub(super) fn valid_live_segment(
        &self,
        segment: &LiveWalSegment,
        binding: &LiveTargetBinding,
        epoch: u64,
        global_offset: u64,
    ) -> bool {
        segment.database == self.expected.inventory.database
            && segment.partition == self.expected.partition
            && segment.epoch == epoch
            && segment.generation == epoch
            && segment.bytes == self.expected.wal_file_bytes
            && segment.bytes != 0
            && segment.file_index == global_offset / segment.bytes
            && segment.block_size == binding.block_size
            && segment.bytes == binding.bytes
            && segment.block_size >= 512
            && segment.block_size <= 4096
            && segment.block_size.is_power_of_two()
            && segment.bytes.is_multiple_of(u64::from(segment.block_size))
    }

    /// Validate member geometry against a retained file grant without copying it.
    ///
    /// Everything is derived from the requested address: its segment generation
    /// names the epoch/generation of the segment and its offset the file.
    pub(super) fn valid_live_record_geometry(
        &self,
        segment: &LiveWalSegment,
        binding: &LiveTargetBinding,
        member: &PhysicalValueAddress,
        offset: u64,
        len: u64,
    ) -> bool {
        self.valid_live_segment(segment, binding, member.segment_generation, member.offset)
            && self.valid_record_range(segment.bytes, member, offset, len)
    }

    /// The reply range must be exactly the member frame the address names,
    /// inside one WAL file: in-file offset, the address length, no overflow.
    pub(super) fn valid_record_range(
        &self,
        file_bytes: u64,
        member: &PhysicalValueAddress,
        offset: u64,
        len: u64,
    ) -> bool {
        member.partition == self.expected.partition
            && (member.len as usize) >= crate::crc::CrcFrame::CRC_HEADER_LENGTH
            && len == u64::from(member.len)
            && member.offset.checked_rem(file_bytes) == Some(offset)
            && offset.checked_add(len).is_some_and(|end| end <= file_bytes)
    }

    pub fn resolve_live_records(
        &mut self,
        authority_epoch: u64,
        members: &[PhysicalValueAddress],
    ) -> Result<LiveRecordLocations, TcpError> {
        if members.is_empty() || members.len() > self.max_reads.min(256) {
            return Err(TcpError::new("live record count exceeds negotiated bound"));
        }
        match self.request(Request::ResolveLiveRecords {
            authority_epoch,
            members: members.to_vec(),
        })? {
            Response::LiveRecords(locations) => {
                if locations.epoch_pin_token == [0; 16]
                    || locations.entries.len() != members.len()
                    || !locations
                        .entries
                        .iter()
                        .zip(members)
                        .all(|(entry, member)| {
                            entry.member == *member
                                && self.valid_live_record_geometry(
                                    &entry.segment,
                                    &entry.binding,
                                    member,
                                    entry.offset,
                                    entry.len,
                                )
                        })
                {
                    return self
                        .invalid_live_metadata(authority_epoch, Some(locations.epoch_pin_token));
                }
                Ok(locations)
            }
            response => self.invalid_live_response(authority_epoch, response),
        }
    }

    /// Validate one `ReplayLiveWal` page: `next` is a WAL byte offset beyond
    /// `from`, and a page may exceed `limit` by at most one whole group.
    pub(super) fn validate_live_recovery_page(
        &mut self,
        response: Response,
        authority_epoch: u64,
        source_epoch: u64,
        from: usize,
        limit: usize,
    ) -> Result<LiveRecoveryPage, TcpError> {
        match response {
            Response::LiveRecovery(page) => {
                if page.epoch_pin_token == [0; 16]
                    || page.entries.len()
                        > limit.max(self.expected.group_limits.max_batches as usize)
                    || !page
                        .next
                        .is_none_or(|next| !page.entries.is_empty() && next > from)
                {
                    return self.invalid_live_metadata(authority_epoch, Some(page.epoch_pin_token));
                }
                let mut entries = Vec::with_capacity(page.entries.len());
                for entry in page.entries {
                    if entry.receipt.version.epoch != source_epoch
                        || entry.receipt.id.database != self.expected.inventory.database
                        || self.expected.inventory.partition_for(entry.receipt.id).ok()
                            != Some(self.expected.partition)
                        || entry.receipt.address.partition != self.expected.partition
                        || entry.receipt.address.segment_generation != source_epoch
                        || !self.valid_live_segment(
                            &entry.segment,
                            &entry.binding,
                            source_epoch,
                            entry.receipt.address.offset,
                        )
                        || entry.offset != entry.receipt.address.offset % entry.segment.bytes
                        || entry.len != u64::from(entry.receipt.address.len)
                        || entry
                            .offset
                            .checked_add(entry.len)
                            .is_none_or(|end| end > entry.segment.bytes)
                    {
                        return self
                            .invalid_live_metadata(authority_epoch, Some(page.epoch_pin_token));
                    }
                    entries.push(LiveRecoveryEntry {
                        receipt: entry.receipt.durable(),
                        segment: entry.segment,
                        binding: entry.binding,
                        offset: entry.offset,
                        len: entry.len,
                    });
                }
                Ok(LiveRecoveryPage {
                    entries,
                    next: page.next,
                    epoch_pin_token: page.epoch_pin_token,
                })
            }
            response => self.invalid_live_response(authority_epoch, response),
        }
    }
    /// Snapshot of actual owner target lifecycle operations.
    pub fn live_target_stats(
        &mut self,
    ) -> Result<crate::distributed::nvmeof::LiveTargetStats, TcpError> {
        match self.request(Request::LiveTargetStats)? {
            Response::LiveTargetStats(stats) => Ok(stats),
            Response::LiveRecords(_) | Response::LiveRecovery(_) => {
                self.broken = true;
                Err(TcpError::new(
                    "unexpected live grant without authority epoch; owner pin may be quarantined",
                ))
            }
            response => self.wrong_variant("LiveTargetStats", &response, "LiveTargetStats"),
        }
    }
    /// Shut down a sealed owner target after all initiator I/O and pins drain.
    pub fn shutdown_live_target(
        &mut self,
        epoch: u64,
    ) -> Result<crate::distributed::nvmeof::LiveTargetStats, TcpError> {
        match self.request(Request::ShutdownLiveTarget { epoch })? {
            Response::LiveTargetStats(stats) if stats.owned_namespace_count == 0 => Ok(stats),
            response => self.invalid_live_response(epoch, response),
        }
    }

    /// Replace an aborted session before the next control RPC: the read lane
    /// calls it before its next read, and the client's lifecycle retry
    /// ([`Client::exchange_lifecycle`]) calls it after a typed timeout on a
    /// retry-safe request. A healthy client is left unchanged.
    ///
    /// The aborted session leaves no session behind, so the next control RPC
    /// would otherwise find none. The fresh session reuses the client's
    /// authenticated route, counters, pool and export evidence, so the work
    /// keeps its owner. One absolute deadline, the caller's deadline, bounds
    /// the TCP connect, the transport handshake and the Status reply; each
    /// stage derives its budget from it, so a spent deadline is `TimedOut` and
    /// installs no session. Every error keeps its kind, so the caller decides;
    /// in particular a failed replacement is not a failed subsystem and must
    /// not enter `failed_subsystems`.
    ///
    /// Refused while a live writer or an outstanding exchange exists: an
    /// outcome that is unknown must fail stop, not continue on another session.
    /// The aborted session cleared its input and output buffers (`abort`), and
    /// live NVMe buffers belong to the lane's grants, so no buffer is reused
    /// while DMA or a late reply could still arrive.
    pub(crate) fn replace_read_session(&mut self, deadline: Instant) -> Result<(), TcpError> {
        if !self.broken {
            return Ok(());
        }
        if self.live_writer.is_some() || self.has_pending_io() {
            return Err(TcpError::with_kind(
                io::ErrorKind::NotConnected,
                "live writer or exchange outstanding; the read session cannot be replaced",
            ));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(TcpError::with_kind(
                io::ErrorKind::TimedOut,
                "read deadline expired before the session replacement",
            ));
        }
        let route = self.route.clone();
        let mut fresh = super::connect_shared::connect(
            &route.endpoint,
            &route.tls,
            route.config.clone(),
            route.expected.clone(),
            &route.shape,
            super::connect_shared::SessionSetup {
                deadline,
                timeout: route.timeout,
                progress: None,
            },
        )?;
        fresh.route = route;
        fresh.live_config = self.live_config.clone();
        fresh.live_pool = self.live_pool.clone();
        fresh.live_counters = self.live_counters.clone();
        fresh.live_metrics = self.live_metrics.clone();
        fresh.live_exports = self.live_exports.clone();
        fresh.live_archive = self.live_archive.clone();
        fresh.archive_plan = self.archive_plan;
        // A new control session: every pin of the old one is gone on the
        // owner, so grants of the old session must not be reused.
        fresh.read_session = self.read_session.saturating_add(1);
        fresh.diagnostics = self.diagnostics;
        fresh.page_limit = self.page_limit;
        fresh.max_reads = self.max_reads;
        fresh.polling = self.polling;
        #[cfg(test)]
        {
            fresh.synthetic_permanent_pin = self.synthetic_permanent_pin;
            fresh.reactor.control_cap = self.reactor.control_cap.take();
        }
        #[cfg(any(test, feature = "test-utils"))]
        {
            fresh.live_write_local_fixture = self.live_write_local_fixture;
        }
        *self = fresh;
        Ok(())
    }

    /// Test only: point the authenticated route at another endpoint, so a test
    /// exercises a refused replacement without building a second owner. The
    /// session itself is unchanged; mark it broken first.
    #[cfg(test)]
    pub(crate) fn rebind_endpoint_for_test(&mut self, endpoint: &str) {
        self.route.endpoint = endpoint.to_owned();
    }
}
