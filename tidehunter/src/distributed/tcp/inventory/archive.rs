//! Owner-side read-only archive snapshot built at open for older sealed
//! generations. The archive is returned only after old subsystems are
//! disabled; it never gains namespaces during the incarnation.

use super::*;
use crate::distributed::nvmeof::LiveQueueGeometry;
use crate::distributed::nvmeof::live_storage::{
    LiveWalSegment, MAX_ARCHIVE_SHARDS, archive_export_name, archive_shard_count,
    archive_shard_nqn, archive_shard_range,
};
use crate::distributed::nvmeof::target_accounting::ControllerBudgetExhausted;
use crate::distributed::tcp::live_wire::{
    ArchiveRetiredEntry, ArchiveShardState, LiveArchiveEntry, LiveArchiveMapPage, LiveArchiveReady,
    LiveArchiveShard,
};
use bincode::Options;
use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;

/// One accepted archive retirement request whose durable root is installed.
#[derive(Clone)]
pub(super) struct PendingArchiveRetirement {
    pub(super) victims: Vec<(u64, u64)>,
    pub(super) durable_victims: Vec<(u64, u64)>,
}

#[derive(Clone)]
pub(super) struct LiveArchiveState {
    pub(super) epoch: u64,
    pub(super) map_revision: u64,
    pub(super) shards: Vec<LiveArchiveShard>,
    pub(super) entries: Vec<LiveArchiveEntry>,
    pub(super) status_revision: u64,
    pub(super) retired: BTreeMap<(u64, u64), (ArchiveRetiredEntry, u64)>,
    pub(super) pending: BTreeMap<u64, PendingArchiveRetirement>,
}

impl LiveArchiveState {
    fn ready(&self) -> LiveArchiveReady {
        LiveArchiveReady {
            epoch: self.epoch,
            map_revision: self.map_revision,
            archive_shards: self.shards.clone(),
            entry_count: self.entries.len() as u64,
        }
    }
}

impl NodeInventory {
    /// Retained sealed live files of generations older than `epoch`, sorted by
    /// identity. Pending-retirement and absent files are excluded.
    pub(in crate::distributed::tcp) fn retained_archive_segments(
        &self,
        epoch: u64,
        target: Option<&LiveTarget>,
    ) -> Result<Vec<LiveWalSegment>, TcpError> {
        let mut segments = Vec::new();
        let sealed_epochs: Vec<u64> = self
            .manifest
            .epochs
            .iter()
            .filter(|entry| entry.epoch < epoch && entry.state == EpochState::Sealed)
            .map(|entry| entry.epoch)
            .collect();
        for sealed_epoch in sealed_epochs {
            let log = self
                .logs
                .get(&sealed_epoch)
                .cloned()
                .ok_or_else(|| TcpError::new("sealed archive generation missing"))?;
            let file_bytes = log.config().wal_file_bytes;
            let mut after = None;
            loop {
                let page = log.wal_file_page(after, 256).map_err(TcpError::component)?;
                let Some(last) = page.last().copied() else {
                    break;
                };
                for offset in page {
                    if log.is_pending_file_retirement(offset) {
                        continue;
                    }
                    let file_index = offset / file_bytes;
                    match log.live_segment(file_index) {
                        Ok(segment) => {
                            let metadata =
                                fs::metadata(&segment.path).map_err(TcpError::component)?;
                            if metadata.blocks().saturating_mul(512) < segment.bytes {
                                if let Some(target) = target
                                    && target
                                        .sealed_file(&segment.path)
                                        .map_err(TcpError::component)?
                                        .is_some()
                                {
                                    return Err(TcpError::new(
                                        "marked sealed WAL file has invalid geometry",
                                    ));
                                }
                                // An unallocated successor file has no live data.
                                continue;
                            }
                            segments.push(segment);
                        }
                        Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                        }
                        // An unallocated successor file is empty or holds only
                        // a preallocated fragment; it has no live segment. A
                        // marked file with another length is a damaged retained
                        // file and is refused before it can disappear silently.
                        Err(StorageError::Invalid("invalid live namespace geometry")) => {
                            if let Some(target) = target
                                && target
                                    .sealed_file(&log.live_file_path(file_index))
                                    .map_err(TcpError::component)?
                                    .is_some()
                            {
                                return Err(TcpError::new(
                                    "marked sealed WAL file has invalid geometry",
                                ));
                            }
                        }
                        Err(error) => return Err(TcpError::component(error)),
                    }
                }
                after = Some(last);
            }
        }
        segments.sort_by_key(|segment| (segment.generation, segment.file_index));
        if segments.windows(2).any(|pair| {
            (pair[0].generation, pair[0].file_index) == (pair[1].generation, pair[1].file_index)
        }) {
            return Err(TcpError::new("duplicate archived file identity"));
        }
        Ok(segments)
    }

    /// Build the read-only archive for `epoch` from retained sealed files of
    /// older generations, verify it under private commissioning, then disable
    /// every old incarnation subsystem and return the single ready barrier.
    pub(in crate::distributed::tcp) fn open_live_archive<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
        geometry: LiveQueueGeometry,
        expected_shard_count: u32,
        archive_shards: Option<u32>,
        write_geometry: LiveQueueGeometry,
    ) -> Result<LiveArchiveReady, TcpError> {
        geometry.validate().map_err(TcpError::new)?;
        write_geometry.validate().map_err(TcpError::new)?;
        if geometry.poll_queues > 1 || write_geometry.poll_queues > 1 {
            return Err(TcpError::new(
                "archive poll geometry exceeds configured mode",
            ));
        }
        inventory.active(epoch)?;
        if archive_shards.is_some_and(|shards| !(1..=MAX_ARCHIVE_SHARDS).contains(&shards)) {
            return Err(TcpError::new("invalid archive shard count"));
        }
        if let Some(existing) = inventory
            .live_archive
            .as_ref()
            .filter(|archive| archive.epoch == epoch)
        {
            if inventory.archive_shards != archive_shards {
                return Err(TcpError::new(
                    "archive shard count differs from the open archive",
                ));
            }
            return Ok(existing.ready());
        }
        let mut target_slot = live_target(inventory, slot)?;
        let target = target_slot
            .as_mut()
            .ok_or_else(|| TcpError::new("live archive requires a configured live target"))?;
        let segments = inventory.retained_archive_segments(epoch, Some(target))?;
        let files = u64::try_from(segments.len()).unwrap_or(u64::MAX);
        let expected_shards = u32::try_from(archive_shard_count(files, archive_shards))
            .map_err(|_| TcpError::new("archive shard count exceeds u32"))?;
        if expected_shard_count != expected_shards {
            return Err(TcpError::new(
                "archive shard count differs from retained files",
            ));
        }
        // Validate the owner MR/QP inequality before any archive configfs
        // object is created. The old attached controllers are still linked
        // until the archive is verified and published.
        let current_shards = u64::from(inventory.current_controller_count(epoch)?);
        let old_attached = u64::from(inventory.old_attached_controller_count(epoch));
        let old_geometry = LiveQueueGeometry {
            io_queues: write_geometry.io_queues.max(geometry.io_queues),
            poll_queues: write_geometry.poll_queues.max(geometry.poll_queues),
            queue_size: write_geometry.queue_size.max(geometry.queue_size),
        };
        inventory
            .archive_budget
            .validate_archive(
                current_shards,
                write_geometry,
                u64::from(expected_shards),
                geometry,
                old_attached,
                old_geometry,
            )
            .map_err(|error: ControllerBudgetExhausted| {
                TcpError::with_kind(io::ErrorKind::OutOfMemory, error.to_string())
            })?;
        inventory.write_geometry = Some(write_geometry);
        let database = inventory.config.partition.inventory.database;
        let partition = inventory.config.partition.partition;
        let mut shards = Vec::new();
        let mut entries = Vec::new();
        let mut archive_bindings = Vec::new();
        for shard_index in 0..expected_shards {
            let (start, len) = archive_shard_range(
                files,
                u64::from(expected_shards),
                u64::from(shard_index),
                archive_shards,
            );
            let start = usize::try_from(start).unwrap_or(usize::MAX);
            let end = start.saturating_add(usize::try_from(len).unwrap_or(usize::MAX));
            let chunk = segments
                .get(start..end)
                .ok_or_else(|| TcpError::new("archive shard range exceeds retained files"))?;
            let nqn = archive_shard_nqn(database, partition, epoch, shard_index);
            let mut items = Vec::with_capacity(chunk.len());
            for (slot, segment) in chunk.iter().enumerate() {
                let slot = slot as u64;
                let name = archive_export_name(
                    database,
                    partition,
                    epoch,
                    shard_index,
                    slot,
                    segment.generation,
                    segment.file_index,
                );
                items.push((name.clone(), live_file(segment)));
                entries.push(LiveArchiveEntry {
                    generation: segment.generation,
                    file_index: segment.file_index,
                    shard: shard_index,
                    archive_nqn: nqn.clone(),
                    nsid: name.nsid,
                    uuid: name.uuid,
                    bytes: segment.bytes,
                    readonly: true,
                });
            }
            let (address, service, transport) = target.endpoint();
            let reused = inventory.released(|| target.reuse_archive_shard(&nqn, &items));
            let bindings = match reused {
                Ok(Some(bindings)) => bindings,
                Ok(None) => inventory
                    .released(|| target.export_archive_shard(&nqn, &items))
                    .map_err(TcpError::component)?,
                Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                    // A staged shard whose set differs from the actual archive
                    // set is torn down and rebuilt from the actual set.
                    inventory
                        .released(|| target.revoke_archive_subsystems(std::slice::from_ref(&nqn)))
                        .map_err(TcpError::component)?;
                    inventory
                        .released(|| target.export_archive_shard(&nqn, &items))
                        .map_err(TcpError::component)?
                }
                Err(error) => return Err(TcpError::component(error)),
            };
            if bindings.len() != chunk.len() {
                return Err(TcpError::new("archive export binding count differs"));
            }
            for (segment, binding) in chunk.iter().zip(bindings) {
                archive_bindings.push((segment.clone(), binding));
            }
            shards.push(LiveArchiveShard {
                shard: shard_index,
                nqn,
                address,
                service,
                transport,
                geometry,
                allocated_namespaces: u32::try_from(chunk.len()).unwrap_or(u32::MAX),
                live_namespaces: u32::try_from(chunk.len()).unwrap_or(u32::MAX),
                state: ArchiveShardState::Active,
            });
        }
        // All shards are staged privately and verified before any is public.
        for shard in &shards {
            inventory
                .released(|| target.publish_archive_shard(&shard.nqn))
                .map_err(TcpError::component)?;
        }
        // The archive is built and verified before any old subsystem is
        // disabled. Keep the active epoch's current subsystem and the new
        // archive. Old archive shards are read-only and superseded by the new
        // archive: keep them through the synchronous sweep, unpublish them so
        // no new controller can attach, and defer their namespace teardown
        // until after the new archive serves. The old writable subsystem is
        // revoked synchronously, so fencing holds before ArchiveReady.
        let mut keep_nqns: Vec<String> = shards.iter().map(|shard| shard.nqn.clone()).collect();
        for ((binding_epoch, _), (_, binding, _)) in &inventory.live_bindings {
            if *binding_epoch == epoch && !keep_nqns.iter().any(|nqn| nqn == &binding.nqn) {
                keep_nqns.push(binding.nqn.clone());
            }
        }
        let old_archive_nqns: Vec<String> = inventory
            .released(|| target.owned_archive_subsystem_nqns())
            .map_err(TcpError::component)?
            .into_iter()
            .filter(|nqn| !keep_nqns.iter().any(|keep| keep == nqn))
            .collect();
        let mut sweep_keep = keep_nqns.clone();
        sweep_keep.extend(old_archive_nqns.iter().cloned());
        inventory
            .released(|| target.revoke_except_subsystems(&sweep_keep))
            .map_err(TcpError::component)?;
        if !old_archive_nqns.is_empty() {
            inventory
                .released(|| target.unpublish_subsystems(&old_archive_nqns))
                .map_err(TcpError::component)?;
            inventory.pending_archive_revoke = old_archive_nqns;
        }
        inventory
            .live_bindings
            .retain(|(binding_epoch, _), _| *binding_epoch >= epoch);
        for (segment, binding) in archive_bindings {
            let key = (segment.generation, segment.file_index);
            if inventory.live_bindings.contains_key(&key) {
                return Err(TcpError::new("duplicate archived live binding"));
            }
            inventory
                .live_bindings
                .insert(key, (segment, binding, false));
        }
        let state = LiveArchiveState {
            epoch,
            map_revision: 1,
            shards,
            entries,
            status_revision: 0,
            retired: BTreeMap::new(),
            pending: BTreeMap::new(),
        };
        let ready = state.ready();
        inventory.archive_shards = archive_shards;
        inventory.live_archive = Some(state);
        Ok(ready)
    }

    /// Retained sealed segments for staging `epoch`, or empty when the live
    /// archive is already at or beyond `epoch`.
    pub(in crate::distributed::tcp) fn staging_segments<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
    ) -> Result<Vec<LiveWalSegment>, TcpError> {
        if inventory
            .live_archive
            .as_ref()
            .is_some_and(|archive| archive.epoch >= epoch)
        {
            return Ok(Vec::new());
        }
        let mut target_slot = live_target(inventory, slot)?;
        let Some(target) = target_slot.as_mut() else {
            return Ok(Vec::new());
        };
        inventory.retained_archive_segments(epoch, Some(target))
    }

    /// Stage one archive shard chunk of the next epoch ahead of reopen: export
    /// and commission every retained sealed file into the shard for `epoch`,
    /// then unpublish it so no controller can attach until `open_live_archive`
    /// publishes it. A failure leaves the seal durable and the target healthy;
    /// the next open falls back to the full build.
    pub(in crate::distributed::tcp) fn stage_next_archive_chunk<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
        shard: u32,
        chunk: &[LiveWalSegment],
    ) -> Result<(), TcpError> {
        let mut target_slot = live_target(inventory, slot)?;
        let Some(target) = target_slot.as_mut() else {
            return Ok(());
        };
        let database = inventory.config.partition.inventory.database;
        let partition = inventory.config.partition.partition;
        let nqn = archive_shard_nqn(database, partition, epoch, shard);
        // Never touch a shard that is already part of the live archive: a late
        // stager must not unpublish or tear down the current archive shard.
        if inventory.live_archive.as_ref().is_some_and(|archive| {
            archive.epoch >= epoch || archive.shards.iter().any(|shard| shard.nqn == nqn)
        }) {
            return Ok(());
        }
        let mut items = Vec::with_capacity(chunk.len());
        for (slot, segment) in chunk.iter().enumerate() {
            let slot = slot as u64;
            let name = archive_export_name(
                database,
                partition,
                epoch,
                shard,
                slot,
                segment.generation,
                segment.file_index,
            );
            items.push((name, live_file(segment)));
        }
        let reused = inventory.released(|| target.reuse_archive_shard(&nqn, &items));
        match reused {
            Ok(Some(_)) => {}
            Ok(None) => {
                let exported =
                    inventory.released(|| target.export_archive_shard_staged(&nqn, &items));
                if let Err(error) = exported {
                    if let Err(cleanup) = inventory
                        .released(|| target.revoke_archive_subsystems(std::slice::from_ref(&nqn)))
                    {
                        return Err(TcpError::new(format!(
                            "archive staging export failed: {error}; cleanup failed: {cleanup}"
                        )));
                    }
                    return Err(TcpError::component(error));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                inventory
                    .released(|| target.revoke_archive_subsystems(std::slice::from_ref(&nqn)))
                    .map_err(TcpError::component)?;
                let exported =
                    inventory.released(|| target.export_archive_shard_staged(&nqn, &items));
                if let Err(error) = exported {
                    if let Err(cleanup) = inventory
                        .released(|| target.revoke_archive_subsystems(std::slice::from_ref(&nqn)))
                    {
                        return Err(TcpError::new(format!(
                            "archive staging export failed: {error}; cleanup failed: {cleanup}"
                        )));
                    }
                    return Err(TcpError::component(error));
                }
            }
            Err(error) => return Err(TcpError::component(error)),
        }
        inventory
            .released(|| target.unpublish_subsystems(std::slice::from_ref(&nqn)))
            .map_err(TcpError::component)?;
        Ok(())
    }

    /// Tear down every staged archive shard that is not part of the current
    /// archive snapshot. A retirement that frees a sealed file must not leave
    /// a staged shard exporting it; the next open falls back to the full build.
    pub(in crate::distributed::tcp) fn invalidate_staged_archive<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
    ) -> Result<(), TcpError> {
        let mut target_slot = live_target(inventory, slot)?;
        let Some(target) = target_slot.as_mut() else {
            return Ok(());
        };
        let keep: Vec<String> = inventory
            .live_archive
            .as_ref()
            .map(|archive| {
                archive
                    .shards
                    .iter()
                    .map(|shard| shard.nqn.clone())
                    .collect()
            })
            .unwrap_or_default();
        let staged: Vec<String> = inventory
            .released(|| target.owned_archive_subsystem_nqns())
            .map_err(TcpError::component)?
            .into_iter()
            .filter(|nqn| !keep.iter().any(|keep| keep == nqn))
            .collect();
        if !staged.is_empty() {
            inventory
                .released(|| target.revoke_archive_subsystems(&staged))
                .map_err(TcpError::component)?;
        }
        Ok(())
    }

    /// Stage every archive shard of the next epoch. The background stager
    /// computes the segments once and calls `stage_next_archive_chunk` per
    /// shard so the lifecycle gate is released between shards; this wrapper is
    /// for direct callers and tests.
    #[cfg(test)]
    pub(in crate::distributed::tcp) fn stage_next_archive<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
    ) -> Result<(), TcpError> {
        let segments = Self::staging_segments(inventory, slot, epoch)?;
        let files = u64::try_from(segments.len()).unwrap_or(u64::MAX);
        let shard_count = archive_shard_count(files, inventory.archive_shards);
        for shard in 0..shard_count {
            let (start, len) =
                archive_shard_range(files, shard_count, shard, inventory.archive_shards);
            let start = usize::try_from(start).unwrap_or(usize::MAX);
            let end = start.saturating_add(usize::try_from(len).unwrap_or(usize::MAX));
            let chunk = segments
                .get(start..end)
                .ok_or_else(|| TcpError::new("archive shard range exceeds retained files"))?;
            let shard = u32::try_from(shard)
                .map_err(|_| TcpError::new("archive shard index exceeds u32"))?;
            Self::stage_next_archive_chunk(inventory, slot, epoch, shard, chunk)?;
        }
        Ok(())
    }

    /// The read-only binding of an archived file, installed in `live_bindings`
    /// by `open_live_archive`. Returns `None` for a file outside the immutable
    /// archive snapshot so the caller publishes a current-generation export.
    pub(in crate::distributed::tcp) fn live_archive_binding(
        &self,
        generation: u64,
        file_index: u64,
    ) -> Option<crate::distributed::nvmeof::live_storage::LiveTargetBinding> {
        let archive = self.live_archive.as_ref()?;
        let key = (generation, file_index);
        if archive
            .entries
            .binary_search_by_key(&key, |entry| (entry.generation, entry.file_index))
            .is_err()
        {
            return None;
        }
        self.live_bindings
            .get(&key)
            .map(|(_, binding, _)| binding.clone())
    }

    /// Bounded page of the immutable archive snapshot. Tombstones are applied
    /// by later retirement status overlays; this PR2 page is the open snapshot.
    pub(in crate::distributed::tcp) fn live_archive_page(
        &self,
        epoch: u64,
        map_revision: u64,
        after: Option<(u64, u64)>,
        limit: u16,
        frame_limit: usize,
    ) -> Result<LiveArchiveMapPage, TcpError> {
        if limit == 0 || limit > 256 {
            return Err(TcpError::new("archive map page exceeds bound"));
        }
        let archive = self
            .live_archive
            .as_ref()
            .filter(|archive| archive.epoch == epoch)
            .ok_or_else(|| TcpError::new("archive snapshot is not open for this epoch"))?;
        if archive.map_revision != map_revision {
            return Err(TcpError::new("archive map revision differs"));
        }
        let start = archive.entries.partition_point(|entry| {
            after.is_some_and(|after| (entry.generation, entry.file_index) <= after)
        });
        let remaining = &archive.entries[start..];
        if remaining.is_empty() {
            return Ok(LiveArchiveMapPage {
                epoch,
                map_revision,
                entries: Vec::new(),
                shards: archive.shards.clone(),
                next: None,
            });
        }
        let page_size = |entries: Vec<LiveArchiveEntry>, next: Option<(u64, u64)>| {
            let page = LiveArchiveMapPage {
                epoch,
                map_revision,
                entries,
                shards: archive.shards.clone(),
                next,
            };
            let body = Response::LiveArchiveMap(page.clone());
            // Size without the frame limit so an oversized page is reduced
            // instead of failing the codec's size check.
            wire_codec(usize::MAX)
                .serialized_size(&crate::distributed::tcp::reactor::Envelope {
                    protocol: crate::distributed::tcp::PROTOCOL,
                    id: u64::MAX,
                    body: &body,
                })
                .map(|size| (size, page))
        };
        let first = remaining[0].clone();
        let first_key = (first.generation, first.file_index);
        let (first_size, _) =
            page_size(vec![first.clone()], Some(first_key)).map_err(TcpError::component)?;
        if first_size > frame_limit as u64 {
            return Err(TcpError::new("archive map frame cannot carry one entry"));
        }
        let mut take = usize::from(limit).min(remaining.len());
        loop {
            let entries = remaining[..take].to_vec();
            let next = (start + take < archive.entries.len()).then(|| {
                let last = &remaining[take - 1];
                (last.generation, last.file_index)
            });
            let (size, page) = page_size(entries, next).map_err(TcpError::component)?;
            if size <= frame_limit as u64 {
                return Ok(page);
            }
            if take == 1 {
                return Err(TcpError::new("archive map frame cannot carry one entry"));
            }
            take -= 1;
        }
    }
}

#[cfg(test)]
#[path = "archive_tests.rs"]
mod tests;
