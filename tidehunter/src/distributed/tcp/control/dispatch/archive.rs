//! The live archive: its open, map pages, file retirement and shards.

use super::*;

impl ControlContext {
    pub(super) fn open_live_archive(
        &self,
        epoch: u64,
        geometry: LiveQueueGeometry,
        archive_shards: u32,
        write_geometry: LiveQueueGeometry,
    ) -> Result<Response, TcpError> {
        self.hooks.before_open_live_archive();
        let _gate = self.live_control_gate.lock();
        self.join_archive_stager();
        let mut lifecycle = self.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        let ready = match NodeInventory::open_live_archive(
            &mut inventory,
            &mut lifecycle,
            epoch,
            geometry,
            archive_shards,
            write_geometry,
        ) {
            Ok(ready) => {
                *self.failed_archive_stage.lock() = None;
                ready
            }
            Err(error) => {
                let staging = self.failed_archive_stage.lock().take();
                return Err(match staging {
                    Some(staging) => {
                        TcpError::new(format!("{error}; prior archive staging failed: {staging}"))
                    }
                    None => error,
                });
            }
        };
        let pending = std::mem::take(&mut inventory.pending_archive_revoke);
        if !pending.is_empty() {
            self.spawn_archive_revoke(pending);
        }
        self.hooks.after_open_live_archive();
        Ok(Response::LiveArchiveReady(ready))
    }
    pub(super) fn live_archive_map_page(
        &self,
        epoch: u64,
        map_revision: u64,
        after: Option<(u64, u64)>,
        limit: u16,
        limits: TcpLimits,
    ) -> Result<Response, TcpError> {
        let inventory = self.inventory.lock();
        let page = inventory.live_archive_page(
            epoch,
            map_revision,
            after,
            limit,
            limits.max_frame_bytes,
        )?;
        Ok(Response::LiveArchiveMap(page))
    }
    pub(super) fn retire_archive_files(
        &self,
        epoch: u64,
        request_id: u64,
        victims: Vec<live_wire::ArchiveRetirementVictim>,
        proofs: Vec<crate::distributed::storage::RetireProof>,
    ) -> Result<Response, TcpError> {
        self.settle_archive_revoker()?;
        let _gate = self.live_control_gate.lock();
        self.join_archive_stager();
        let mut lifecycle = self.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        NodeInventory::invalidate_staged_archive(&mut inventory, &mut lifecycle)?;
        let accepted = NodeInventory::retire_archive_files(
            &mut inventory,
            epoch,
            request_id,
            &victims,
            &proofs,
        )?;
        Ok(Response::RetireArchiveFilesAccepted(accepted))
    }
    pub(super) fn archive_retirement_status(
        &self,
        epoch: u64,
        include_carryover: bool,
        after_status_revision: Option<u64>,
        after_retired: Option<(u64, u64)>,
        limit: u16,
        limits: TcpLimits,
    ) -> Result<Response, TcpError> {
        let inventory = self.inventory.lock();
        let reply = inventory.live_archive_retirement_status(
            epoch,
            include_carryover,
            after_status_revision,
            after_retired,
            limit,
            limits.max_frame_bytes,
        )?;
        Ok(Response::LiveArchiveRetirementStatus(reply))
    }
    pub(super) fn ack_archive_retirement(
        &self,
        epoch: u64,
        request_id: u64,
        identities: Vec<(u64, u64)>,
        map_revision: u64,
    ) -> Result<Response, TcpError> {
        self.settle_archive_revoker()?;
        let _gate = self.live_control_gate.lock();
        self.join_archive_stager();
        let mut lifecycle = self.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        NodeInventory::invalidate_staged_archive(&mut inventory, &mut lifecycle)?;
        let acked = NodeInventory::ack_archive_retirement(
            &mut inventory,
            &mut lifecycle,
            epoch,
            request_id,
            &identities,
            map_revision,
        )?;
        Ok(Response::ArchiveRetirementAcked(acked))
    }
    pub(super) fn delete_archive_shard(
        &self,
        epoch: u64,
        shard: u32,
        request_id: u64,
    ) -> Result<Response, TcpError> {
        let _gate = self.live_control_gate.lock();
        let mut lifecycle = self.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        let deleted = NodeInventory::delete_archive_shard(
            &mut inventory,
            &mut lifecycle,
            epoch,
            shard,
            request_id,
        )?;
        Ok(Response::ArchiveShardDeleted(deleted))
    }
}
