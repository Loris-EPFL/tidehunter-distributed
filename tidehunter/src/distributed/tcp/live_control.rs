//! Authenticated, metadata-only control for direct live WAL access.

use super::*;
use crate::distributed::codec::ReplayBatch;
use crate::distributed::nvmeof::live_storage::{
    LiveTargetBinding, LiveWalSegment, archive_export_name, archive_shard_nqn,
};
use crate::distributed::tcp::live_wire::ReplayCursor;
use crate::distributed::tcp::live_wire::{ArchiveShardState, LiveArchiveEntry, LiveArchiveShard};
use std::collections::BTreeMap;

mod archive_map;
#[cfg_attr(
    not(any(test, feature = "test-utils")),
    path = "live_control/no_local_fixture.rs"
)]
#[cfg_attr(
    any(test, feature = "test-utils"),
    path = "live_control/local_fixture.rs"
)]
pub(crate) mod local_fixture;
#[cfg(test)]
mod test_access;

pub(crate) use archive_map::ClientLiveArchive;

/// One replay page as its replies arrive: a reply may end inside a group, and
/// inside a batch of it.
#[derive(Default)]
pub(super) struct ReplayAssembly {
    pub(super) batches: Vec<(ReplayBatch, DurableBatch)>,
    /// The batch the last reply ended inside, and its members so far.
    part: Option<(DurableBatch, Vec<u8>)>,
}

impl Client {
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
    #[cfg(test)]
    pub fn lease_live_extent(&mut self, epoch: u64) -> Result<LiveLeased, TcpError> {
        self.lease_live_extent_as(epoch, rand::random())
    }

    /// Lease as the call `request`, which a retry after a lost reply repeats.
    pub(crate) fn lease_live_extent_as(
        &mut self,
        epoch: u64,
        request: [u8; 16],
    ) -> Result<LiveLeased, TcpError> {
        match self.request(Request::LeaseLiveExtent { epoch, request })? {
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
    ) -> Result<LiveAdopted, TcpError> {
        let response = self.request(Request::AdoptLiveExtent {
            epoch,
            token,
            through,
            close,
        })?;
        self.validate_live_adoption(response, token, through, close, false)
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
        })?;
        self.validate_live_adoption(response, token, through, false, true)
    }

    pub(crate) fn submit_adopt_live_extent(
        &mut self,
        epoch: u64,
        token: [u8; 16],
        through: u64,
        close: bool,
    ) -> Result<bool, TcpError> {
        let request = Request::AdoptLiveExtent {
            epoch,
            token,
            through,
            close,
        };
        self.submit_control(&request, Instant::now() + request.timeout(self.timeout))
    }

    pub(crate) fn take_adopt_live_extent(
        &mut self,
        token: [u8; 16],
        through: u64,
        close: bool,
    ) -> Option<Result<LiveAdopted, TcpError>> {
        self.take_control()
            .map(|response| self.validate_live_adoption(response?, token, through, close, false))
    }

    /// `allow_closed` admits a closed summary for a request that did not ask to
    /// close: only the write-resume probe of a closing extent passes it, and
    /// that caller then requires the closed frontier to equal its own written
    /// end before the extent is retired.
    fn validate_live_adoption(
        &mut self,
        response: Response,
        token: [u8; 16],
        through: u64,
        close: bool,
        allow_closed: bool,
    ) -> Result<LiveAdopted, TcpError> {
        match response {
            Response::LiveAdopted(reply)
                if reply.adoption.token == token
                    && reply.adoption.adopted_end >= through
                    && reply.adoption.adopted_end.is_multiple_of(8)
                    && (!close || reply.adoption.adopted_end == through)
                    && (reply.adoption.closed == close
                        || (allow_closed && reply.adoption.closed)) =>
            {
                Ok(reply)
            }
            response => self.wrong_variant(
                "AdoptLiveExtent",
                &response,
                "LiveAdopted with matching token, aligned adopted frontier and close state",
            ),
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

    /// Validate one `ReplayLiveWal` reply, add its batches to `page` and return
    /// where the next reply starts. `at` is what this one was asked for; a page
    /// may exceed `limit` by at most one whole group.
    pub(super) fn append_live_recovery_reply(
        &mut self,
        response: Response,
        page: &mut ReplayAssembly,
        authority_epoch: u64,
        source_epoch: u64,
        at: ReplayCursor,
        limit: usize,
    ) -> Result<Option<ReplayCursor>, TcpError> {
        let reply = match response {
            Response::LiveRecovery(reply) => reply,
            response => return self.invalid_live_response(authority_epoch, response),
        };
        let partition = self.expected.partition;
        let refused = |offset: u64, reason: &dyn std::fmt::Display| {
            TcpError::new(format!(
                "invalid replay page of partition {partition} at WAL offset {offset}: {reason}"
            ))
        };
        let next = reply.next;
        // Every reply moves forward, so a page takes a bounded number of them.
        let stalled = next.is_some_and(|next| {
            reply.batches.is_empty()
                || (at.is_split() && next <= at)
                || (!next.is_split() && next.offset <= at.offset)
        });
        if stalled {
            return Err(refused(at.offset, &"the cursor does not advance"));
        }
        let cut = next.is_some_and(|next| next.bytes != 0);
        let count = reply.batches.len();
        for (index, entry) in reply.batches.into_iter().enumerate() {
            let receipt = entry.receipt;
            let offset = receipt.address.offset;
            if receipt.version.epoch != source_epoch
                || receipt.id.database != self.expected.inventory.database
                || receipt.address.partition != partition
                || receipt.address.segment_generation != source_epoch
            {
                return Err(refused(offset, &"a batch of another stream"));
            }
            let receipt = receipt.durable();
            let members = match page.part.take() {
                None => entry.members,
                Some((begun, mut members)) if begun == receipt => {
                    members.extend_from_slice(&entry.members);
                    members
                }
                Some(_) => return Err(refused(offset, &"a cut batch is not continued")),
            };
            let len = receipt.appended().address().len;
            if cut && index + 1 == count {
                if members.len() > len as usize {
                    return Err(refused(offset, &"members longer than their batch"));
                }
                page.part = Some((receipt, members));
            } else {
                let batch = ReplayBatch::decode(&self.shape, members, len)
                    .map_err(|error| refused(offset, &error))?;
                page.batches.push((batch, receipt));
            }
        }
        if page.part.is_some() && !cut {
            return Err(refused(at.offset, &"a cut batch is not continued"));
        }
        if page.batches.len() > limit.max(self.expected.group_limits.max_batches as usize) {
            return Err(refused(at.offset, &"more batches than a page holds"));
        }
        Ok(next)
    }
    /// Snapshot of actual owner target lifecycle operations.
    pub fn live_target_stats(
        &mut self,
    ) -> Result<crate::distributed::nvmeof::LiveTargetStats, TcpError> {
        match self.request(Request::LiveTargetStats)? {
            Response::LiveTargetStats(stats) => Ok(stats),
            Response::LiveRecords(_) => {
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

    /// Replace an aborted session before the next control RPC: the control
    /// actor calls it before its next resolve. A healthy client is left
    /// unchanged.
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
    /// live NVMe buffers belong to the read rings, so no buffer is reused while
    /// DMA or a late reply could still arrive.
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
        fresh.page_limit = self.page_limit;
        fresh.max_reads = self.max_reads;
        local_fixture::carry(self, &mut fresh);
        *self = fresh;
        Ok(())
    }
}
