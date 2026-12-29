//! The queued control requests and their handlers.

use super::*;

mod archive;
mod lifecycle;
mod live_read;

impl ControlContext {
    /// Run one queued request. `drain_log` retires the syncer of a log whose
    /// stream a fence or seal ends.
    pub(super) fn handle_draining(
        &self,
        session: u64,
        request: Request,
        limits: TcpLimits,
        drain_log: impl FnOnce(&Arc<PartitionLog>) -> Result<(), TcpError>,
    ) -> Result<Response, TcpError> {
        // Admission can precede an earlier command's panic or uncertain I/O.
        // Queued work must recheck terminal health before decoding or mutation.
        // A pin release only removes a pin and is not refused.
        if !matches!(&request, Request::ReleaseLiveEpochPin { .. })
            && (self.poison_pending.load(Ordering::Acquire)
                || self.terminal.load(Ordering::Acquire))
            && !self.permits_recovery_control(&request)
        {
            return Err(TcpError::new(
                "log control authority is poisoned; reopen required",
            ));
        }
        match request {
            Request::ReleaseLiveEpochPin { epoch, token } => {
                self.release_live_epoch_pin(epoch, token)
            }
            Request::OpenLiveExports { authority_epoch } => self.open_live_exports(authority_epoch),
            Request::ResolveLiveRecords {
                authority_epoch,
                members,
            } => self.resolve_live_records(session, authority_epoch, members, limits),
            Request::ReplayLiveWal {
                authority_epoch,
                source_epoch,
                from,
                limit,
                require_end,
            } => self.replay_live_wal(
                authority_epoch,
                source_epoch,
                from,
                limit,
                require_end,
                limits,
            ),
            Request::LiveTargetStats => self.live_target_stats(),
            Request::ShutdownLiveTarget { epoch } => self.shutdown_live_target(epoch),
            Request::OpenLiveArchive {
                epoch,
                geometry,
                archive_shards,
                write_geometry,
            } => self.open_live_archive(epoch, geometry, archive_shards, write_geometry),
            Request::LiveArchiveMapPage {
                epoch,
                map_revision,
                after,
                limit,
            } => self.live_archive_map_page(epoch, map_revision, after, limit, limits),
            Request::RetireArchiveFiles {
                epoch,
                request_id,
                victims,
                proofs,
            } => self.retire_archive_files(epoch, request_id, victims, proofs),
            Request::LiveArchiveRetirementStatus {
                epoch,
                include_carryover,
                after_status_revision,
                after_retired,
                limit,
            } => self.archive_retirement_status(
                epoch,
                include_carryover,
                after_status_revision,
                after_retired,
                limit,
                limits,
            ),
            Request::AckArchiveRetirement {
                epoch,
                request_id,
                identities,
                map_revision,
            } => self.ack_archive_retirement(epoch, request_id, identities, map_revision),
            Request::DeleteArchiveShard {
                epoch,
                shard,
                request_id,
            } => self.delete_archive_shard(epoch, shard, request_id),
            Request::FileInventoryPage {
                authority_generation,
                source_generation,
                after,
                limit,
            } => NodeInventory::file_inventory_page(
                &self.inventory,
                authority_generation,
                source_generation,
                after,
                limit,
            )
            .map(|reply| Response::FileInventoryPage(Box::new(reply))),
            Request::RelocationPage {
                authority_generation,
                source_generation,
                from,
                end,
                cut,
                limit,
            } => NodeInventory::relocation_page(
                &self.inventory,
                authority_generation,
                source_generation,
                from,
                end,
                cut,
                limit,
                limits,
            )
            .map(|page| Response::RelocationPage(Box::new(page))),
            Request::RetirementFiles {
                authority_epoch,
                epoch,
                after,
                limit,
            } => {
                // List the sealed stream outside the inventory lock: stream
                // requests overlap this page.
                let log = self
                    .inventory
                    .lock()
                    .retirement_log(authority_epoch, epoch)?;
                log.wal_file_page(after, limit)
                    .map(Response::RetirementFiles)
                    .map_err(TcpError::component)
            }
            Request::RetireWalFiles {
                authority_epoch,
                epoch,
                files,
                witness,
            } => self.retire_wal_files(authority_epoch, epoch, files, witness),
            Request::Status { protocol, database } => Ok(Response::Status(StatusReply::Database(
                self.session_status(protocol, database, limits)?,
            ))),
            Request::Fence {
                epoch,
                holder,
                starts,
                ..
            } => self.fence(epoch, holder, starts, limits, drain_log),
            Request::Seal { epoch } => self.seal(epoch, drain_log),
            Request::PartitionStats => self.partition_stats(),
            Request::InventoryPage(page) => self
                .inventory
                .lock()
                .inventory_page(&page, limits.max_frame_bytes)
                .map(Response::InventoryPage),
            Request::CheckTrimGeneration(check) => self.check_trim_generation(check),
            Request::TrimGeneration(trim) => self.trim_generation(trim),
            Request::LeaseLiveExtent { .. }
            | Request::PreleaseLiveExtent { .. }
            | Request::AdoptLiveExtent { .. } => Err(TcpError::new(
                "live extent requires the stream durability dispatch",
            )),
            // The long-poll needs the control owner's progress hub.
            Request::DurableProgress { .. } => Err(TcpError::new(
                "durable progress poll bypassed the log control owner",
            )),
            // The revision wait needs the control owner's archive retirement hub.
            Request::WaitLiveArchiveRetirementStatus { .. } => Err(TcpError::new(
                "archive retirement status wait bypassed the control owner",
            )),
            Request::ProvisionDatabase { .. } | Request::DropDatabase { .. } => {
                Err(TcpError::with_kind(
                    std::io::ErrorKind::InvalidInput,
                    "provision and drop require a host-scope session",
                ))
            }
            // The reactor answers a renewal and a session probe inline, ahead
            // of this queue, so an exclusive control or a flush barrier can
            // never delay the resume's handshake.
            Request::RenewCoordinatorLease { .. } => {
                Err(TcpError::new("lease renewal requires the session reactor"))
            }
            Request::SessionProbe { .. } => {
                Err(TcpError::new("session probe requires the session reactor"))
            }
        }
    }
}
