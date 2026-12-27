//! Owner side of archive retirement and shard teardown.
//!
//! The durable retirement root is installed before any archive namespace is
//! revoked. The coordinator detaches every holder and acknowledges; only then
//! does the owner disable/remove the namespace, unlink the file and clear the
//! cleanup root. An empty archive shard is deleted after its controller is
//! disconnected.

use super::archive::PendingArchiveRetirement;
use super::*;
use crate::distributed::storage::RetireProof;
use crate::distributed::tcp::live_wire::{
    ArchiveRetiredEntry, ArchiveRetirementAcked, ArchiveRetirementPhase, ArchiveRetirementState,
    ArchiveRetirementVictim, ArchiveShardDeleted, ArchiveShardState,
    LiveArchiveRetirementStatusReply, RetireArchiveFilesAccepted,
};
use std::collections::{BTreeMap, BTreeSet};

fn write_archive_retirement_ledger<H: InventoryAccess>(
    inventory: &mut H,
    victims: &[(u64, u64)],
) -> Result<(), TcpError> {
    let root = inventory.config.root.clone();
    let path = root.join(ARCHIVE_RETIREMENT_PENDING);
    let mut ledger = match fs::symlink_metadata(&path) {
        Ok(_) => read_metadata::<ArchiveRetirementLedger>(&path).map_err(TcpError::component)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => ArchiveRetirementLedger::default(),
        Err(error) => return Err(TcpError::component(error)),
    };
    for victim in victims {
        if !ledger.victims.contains(victim) {
            ledger.victims.push(*victim);
        }
    }
    let bytes = encode_metadata(&ledger).map_err(TcpError::component)?;
    inventory
        .released(|| install_metadata(&root, ARCHIVE_RETIREMENT_PENDING, &bytes))
        .map_err(TcpError::component)
}

fn remove_archive_retirement_ledger_victims<H: InventoryAccess>(
    inventory: &mut H,
    removed: &[(u64, u64)],
) -> Result<(), TcpError> {
    let root = inventory.config.root.clone();
    let path = root.join(ARCHIVE_RETIREMENT_PENDING);
    let mut ledger = match fs::symlink_metadata(&path) {
        Ok(_) => read_metadata::<ArchiveRetirementLedger>(&path).map_err(TcpError::component)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(TcpError::component(error)),
    };
    ledger.victims.retain(|victim| !removed.contains(victim));
    if ledger.victims.is_empty() {
        inventory
            .released(|| fs::remove_file(&path))
            .map_err(TcpError::component)?;
        inventory
            .released(|| File::open(&root)?.sync_all())
            .map_err(TcpError::component)?;
    } else {
        let bytes = encode_metadata(&ledger).map_err(TcpError::component)?;
        inventory
            .released(|| install_metadata(&root, ARCHIVE_RETIREMENT_PENDING, &bytes))
            .map_err(TcpError::component)?;
    }
    Ok(())
}

impl NodeInventory {
    /// Accept an archive retirement request: validate eligibility and proofs,
    /// install the durable retirement root before any namespace revoke, and
    /// return accepted/pending.
    pub(in crate::distributed::tcp) fn retire_archive_files<H: InventoryAccess>(
        inventory: &mut H,
        epoch: u64,
        request_id: u64,
        victims: &[ArchiveRetirementVictim],
        proofs: &[RetireProof],
    ) -> Result<RetireArchiveFilesAccepted, TcpError> {
        if victims.is_empty() || victims.len() > 256 {
            return Err(TcpError::new(
                "archive retirement victim count exceeds bound",
            ));
        }
        if proofs.len() != victims.len() {
            return Err(TcpError::new(
                "archive retirement proofs differ from victims",
            ));
        }
        let bytes = inventory.config.partition.wal_file_bytes;
        let archive = inventory
            .live_archive
            .as_ref()
            .filter(|archive| archive.epoch == epoch)
            .ok_or_else(|| TcpError::new("archive snapshot is not open for this epoch"))?;
        let mut by_generation: BTreeMap<u64, Vec<RetireProof>> = BTreeMap::new();
        for (victim, proof) in victims.iter().zip(proofs) {
            let key = (victim.generation, victim.file_index);
            if archive
                .retired
                .get(&key)
                .is_some_and(|(entry, _)| entry.state == ArchiveRetirementState::Removed)
            {
                return Err(TcpError::with_kind(
                    io::ErrorKind::NotFound,
                    "archive retirement identity has no archive state left",
                ));
            }
            let entry = archive
                .entries
                .iter()
                .find(|entry| (entry.generation, entry.file_index) == key)
                .ok_or_else(|| {
                    TcpError::with_kind(
                        io::ErrorKind::NotFound,
                        "archive retirement identity has no archive state left",
                    )
                })?;
            if proof.file_start != victim.file_index.saturating_mul(bytes) {
                return Err(TcpError::new("archive retirement proof start differs"));
            }
            let _ = entry;
            by_generation
                .entry(victim.generation)
                .or_default()
                .push(*proof);
        }
        let pending_ids: Vec<(u64, u64)> = victims
            .iter()
            .map(|victim| (victim.generation, victim.file_index))
            .collect();
        write_archive_retirement_ledger(inventory, &pending_ids)?;
        // Install the durable root for every generation before any namespace
        // revoke. A Busy reservation leaves that generation pending with no
        // root and no Retiring tombstone.
        let mut durable_generations = BTreeSet::new();
        for (generation, generation_proofs) in &by_generation {
            let log = inventory
                .logs
                .get(generation)
                .cloned()
                .ok_or_else(|| TcpError::new("archive retirement generation missing"))?;
            let reservation = inventory
                .released(|| log.reserve_sealed_retirement(generation_proofs))
                .map_err(TcpError::component)?;
            let Some(reservation) = reservation else {
                continue;
            };
            inventory
                .released(|| log.install_sealed_retirement_root(reservation))
                .map_err(TcpError::component)?;
            durable_generations.insert(*generation);
        }
        let durable_victims: Vec<(u64, u64)> = pending_ids
            .iter()
            .copied()
            .filter(|(generation, _)| durable_generations.contains(generation))
            .collect();
        let durable_root = durable_victims.len() == pending_ids.len();
        let archive = inventory
            .live_archive
            .as_mut()
            .ok_or_else(|| TcpError::new("archive snapshot is not open for this epoch"))?;
        let phase = if durable_root {
            ArchiveRetirementPhase::PendingDetach
        } else {
            ArchiveRetirementPhase::RetirePending
        };
        for victim in victims {
            if !durable_generations.contains(&victim.generation) {
                continue;
            }
            let key = (victim.generation, victim.file_index);
            let nsid = archive
                .entries
                .iter()
                .find(|entry| (entry.generation, entry.file_index) == key)
                .map(|entry| entry.nsid)
                .unwrap_or(0);
            archive.status_revision = archive.status_revision.saturating_add(1);
            let revision = archive.status_revision;
            archive.retired.insert(
                key,
                (
                    ArchiveRetiredEntry {
                        generation: victim.generation,
                        file_index: victim.file_index,
                        nsid,
                        state: ArchiveRetirementState::Retiring,
                    },
                    revision,
                ),
            );
        }
        archive.pending.insert(
            request_id,
            PendingArchiveRetirement {
                victims: pending_ids.clone(),
                durable_victims,
            },
        );
        Ok(RetireArchiveFilesAccepted {
            request_id,
            pending_ids,
            state: phase,
            durable_root,
        })
    }

    /// Incremental or carryover archive retirement status, bounded by the
    /// negotiated frame.
    pub(in crate::distributed::tcp) fn live_archive_retirement_status(
        &self,
        epoch: u64,
        include_carryover: bool,
        after_status_revision: Option<u64>,
        after_retired: Option<(u64, u64)>,
        limit: u16,
        frame_limit: usize,
    ) -> Result<LiveArchiveRetirementStatusReply, TcpError> {
        if limit == 0 || limit > 256 {
            return Err(TcpError::new(
                "archive retirement status limit exceeds bound",
            ));
        }
        let archive = self
            .live_archive
            .as_ref()
            .filter(|archive| archive.epoch == epoch)
            .ok_or_else(|| TcpError::new("archive snapshot is not open for this epoch"))?;
        let (mut retired, full_len): (Vec<ArchiveRetiredEntry>, usize) = if include_carryover {
            let mut entries: Vec<ArchiveRetiredEntry> = archive
                .retired
                .iter()
                .filter(|(key, _)| after_retired.is_none_or(|after| **key > after))
                .map(|(_, (entry, _))| entry.clone())
                .collect();
            // Durable roots survive an owner restart: include pending
            // retirements from sealed logs that are not in the in-memory map.
            let bytes = self.config.partition.wal_file_bytes;
            for (generation, log) in &self.logs {
                if *generation >= archive.epoch {
                    continue;
                }
                for pending in log.pending_file_retirements() {
                    let file_index = pending.start / bytes;
                    let key = (*generation, file_index);
                    if archive.retired.contains_key(&key)
                        || after_retired.is_some_and(|after| key <= after)
                    {
                        continue;
                    }
                    let nsid = archive
                        .entries
                        .iter()
                        .find(|entry| (entry.generation, entry.file_index) == key)
                        .map(|entry| entry.nsid)
                        .unwrap_or(0);
                    entries.push(ArchiveRetiredEntry {
                        generation: *generation,
                        file_index,
                        nsid,
                        state: ArchiveRetirementState::Retiring,
                    });
                }
            }
            entries.sort_by_key(|entry| (entry.generation, entry.file_index));
            let full_len = entries.len();
            entries.truncate(usize::from(limit));
            (entries, full_len)
        } else {
            let mut entries: Vec<(u64, ArchiveRetiredEntry)> = archive
                .retired
                .iter()
                .filter(|(_, (_, revision))| {
                    after_status_revision.is_none_or(|after| *revision > after)
                })
                .map(|(_, (entry, revision))| (*revision, entry.clone()))
                .collect();
            entries.sort_by_key(|(revision, _)| *revision);
            let full_len = entries.len();
            entries.truncate(usize::from(limit));
            (
                entries.into_iter().map(|(_, entry)| entry).collect(),
                full_len,
            )
        };
        let reply = |retired: Vec<ArchiveRetiredEntry>| {
            let next_retired = if include_carryover && retired.len() < full_len {
                retired
                    .last()
                    .map(|entry| (entry.generation, entry.file_index))
            } else {
                None
            };
            let next_status = if !include_carryover && retired.len() < full_len {
                retired.last().and_then(|entry| {
                    archive
                        .retired
                        .get(&(entry.generation, entry.file_index))
                        .map(|(_, revision)| *revision)
                })
            } else {
                None
            };
            LiveArchiveRetirementStatusReply {
                status_revision: archive.status_revision,
                retired,
                shards: archive.shards.clone(),
                next_status,
                next_retired,
                archive_map_revision: archive.map_revision,
            }
        };
        loop {
            let candidate = reply(retired.clone());
            let body = Response::LiveArchiveRetirementStatus(candidate.clone());
            let size = wire_codec(usize::MAX)
                .serialized_size(&crate::distributed::tcp::reactor::Envelope {
                    protocol: crate::distributed::tcp::PROTOCOL,
                    id: u64::MAX,
                    body: &body,
                })
                .map_err(TcpError::component)?;
            if size <= frame_limit as u64 {
                return Ok(candidate);
            }
            if retired.is_empty() {
                return Err(TcpError::new(
                    "archive retirement status frame cannot carry one entry",
                ));
            }
            retired.pop();
        }
    }

    /// Acknowledge an archive retirement after every holder detached: revoke
    /// the archive namespace, unlink the file, and clear the cleanup root.
    /// Durable effects run before the in-memory `Removed` state and shard
    /// count change, so a retry after a partial failure is idempotent.
    pub(in crate::distributed::tcp) fn ack_archive_retirement<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
        request_id: u64,
        identities: &[(u64, u64)],
        map_revision: u64,
    ) -> Result<ArchiveRetirementAcked, TcpError> {
        let archive = inventory
            .live_archive
            .as_ref()
            .filter(|archive| archive.epoch == epoch)
            .ok_or_else(|| TcpError::new("archive snapshot is not open for this epoch"))?;
        if archive.map_revision != map_revision {
            return Err(TcpError::new("archive map revision differs"));
        }
        let bytes = inventory.config.partition.wal_file_bytes;
        let pending = archive.pending.get(&request_id).cloned();
        let mut requested: Vec<(u64, u64)> = identities.to_vec();
        requested.sort_unstable();
        requested.dedup();
        let already_removed: Vec<(u64, u64)> = requested
            .iter()
            .copied()
            .filter(|key| {
                archive
                    .retired
                    .get(key)
                    .is_some_and(|(entry, _)| entry.state == ArchiveRetirementState::Removed)
            })
            .collect();
        let to_process: Vec<(u64, u64)> = requested
            .iter()
            .copied()
            .filter(|key| !already_removed.contains(key))
            .collect();
        if to_process.is_empty() {
            return Ok(ArchiveRetirementAcked {
                request_id,
                identities: already_removed,
            });
        }
        let durable_victims: Vec<(u64, u64)> = to_process
            .iter()
            .copied()
            .filter(|(generation, file_index)| {
                inventory.logs.get(generation).is_some_and(|log| {
                    log.pending_file_retirements()
                        .iter()
                        .any(|entry| entry.start == file_index.saturating_mul(bytes))
                })
            })
            .collect();
        let victims: Vec<(u64, u64)> = match &pending {
            Some(pending) => pending.victims.clone(),
            None => durable_victims.clone(),
        };
        for identity in &to_process {
            let durable = durable_victims.contains(identity)
                || pending
                    .as_ref()
                    .is_some_and(|pending| pending.durable_victims.contains(identity));
            if durable {
                continue;
            }
            let archived = archive
                .entries
                .iter()
                .any(|entry| (entry.generation, entry.file_index) == *identity);
            if archived {
                return Err(TcpError::new(
                    "archive retirement durable root is not installed",
                ));
            }
            return Err(TcpError::with_kind(
                io::ErrorKind::NotFound,
                "archive retirement identity has no archive state left",
            ));
        }
        let pinned: Vec<(u64, u64)> = to_process
            .iter()
            .copied()
            .filter(|(generation, file_index)| {
                inventory.victims_pinned(*generation, &[file_index.saturating_mul(bytes)])
            })
            .collect();
        if !pinned.is_empty() {
            // Busy: the durable root remains and the coordinator retries after
            // its holders detach.
            return Ok(ArchiveRetirementAcked {
                request_id,
                identities: Vec::new(),
            });
        }
        let mut target_slot = live_target(inventory, slot)?;
        let mut removed = Vec::new();
        for (generation, file_index) in &to_process {
            let key = (*generation, *file_index);
            let binding = inventory
                .live_bindings
                .get(&key)
                .map(|(_, binding, _)| binding.clone());
            if let Some(binding) = binding {
                let target = target_slot.as_mut().ok_or_else(|| {
                    TcpError::new("archive retirement requires a configured live target")
                })?;
                inventory
                    .released(|| target.revoke_namespace_only(&binding))
                    .map_err(TcpError::component)?;
                inventory.live_bindings.remove(&key);
            }
            let log = inventory
                .logs
                .get(generation)
                .cloned()
                .ok_or_else(|| TcpError::new("archive retirement generation missing"))?;
            let start = file_index.saturating_mul(bytes);
            let pending_entries: Vec<_> = log
                .pending_file_retirements()
                .into_iter()
                .filter(|entry| entry.start == start)
                .collect();
            let target = target_slot.as_mut().ok_or_else(|| {
                TcpError::new("archive retirement requires a configured live target")
            })?;
            // A superseded subsystem that waits for the deferred teardown can
            // still export the victim.
            inventory
                .released(|| target.revoke_unpublished_file(&log.wal_file_path(start)))
                .map_err(TcpError::component)?;
            inventory
                .released(|| log.unlink_pending_retirements(&pending_entries))
                .map_err(TcpError::component)?;
            inventory
                .released(|| {
                    super::retirement::finish_tombstones(target, &log, &pending_entries, |_| {})
                })
                .map_err(TcpError::component)?;
            inventory
                .released(|| log.clear_retirement_cleanup(&pending_entries))
                .map_err(TcpError::component)?;
            removed.push(key);
        }
        let archive = inventory
            .live_archive
            .as_mut()
            .ok_or_else(|| TcpError::new("archive snapshot is not open for this epoch"))?;
        for key in &removed {
            archive.status_revision = archive.status_revision.saturating_add(1);
            let revision = archive.status_revision;
            let nsid = archive
                .entries
                .iter()
                .find(|entry| (entry.generation, entry.file_index) == *key)
                .map(|entry| entry.nsid)
                .unwrap_or(0);
            archive
                .retired
                .entry(*key)
                .and_modify(|(entry, rev)| {
                    entry.state = ArchiveRetirementState::Removed;
                    *rev = revision;
                })
                .or_insert((
                    ArchiveRetiredEntry {
                        generation: key.0,
                        file_index: key.1,
                        nsid,
                        state: ArchiveRetirementState::Removed,
                    },
                    revision,
                ));
            if let Some(entry) = archive
                .entries
                .iter()
                .find(|entry| (entry.generation, entry.file_index) == *key)
                && let Some(shard) = archive
                    .shards
                    .iter_mut()
                    .find(|shard| shard.shard == entry.shard)
            {
                shard.live_namespaces = shard.live_namespaces.saturating_sub(1);
            }
        }
        remove_archive_retirement_ledger_victims(inventory, &removed)?;
        let archive = inventory
            .live_archive
            .as_mut()
            .ok_or_else(|| TcpError::new("archive snapshot is not open for this epoch"))?;
        let remaining: Vec<(u64, u64)> = victims
            .iter()
            .filter(|identity| !removed.contains(identity))
            .copied()
            .collect();
        if remaining.is_empty() {
            archive.pending.remove(&request_id);
        } else if let Some(pending) = archive.pending.get_mut(&request_id) {
            pending.victims = remaining;
        }
        let mut acked = already_removed;
        acked.extend(removed);
        Ok(ArchiveRetirementAcked {
            request_id,
            identities: acked,
        })
    }

    /// Delete an empty archive shard after its controller disconnected.
    pub(in crate::distributed::tcp) fn delete_archive_shard<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
        shard: u32,
        request_id: u64,
    ) -> Result<ArchiveShardDeleted, TcpError> {
        let archive = inventory
            .live_archive
            .as_ref()
            .filter(|archive| archive.epoch == epoch)
            .ok_or_else(|| TcpError::new("archive snapshot is not open for this epoch"))?;
        let meta = archive
            .shards
            .iter()
            .find(|meta| meta.shard == shard)
            .ok_or_else(|| TcpError::new("archive shard is not in the snapshot"))?;
        if meta.live_namespaces != 0 {
            return Err(TcpError::new("archive shard still has live namespaces"));
        }
        let nqn = meta.nqn.clone();
        let mut target_slot = live_target(inventory, slot)?;
        let target = target_slot.as_mut().ok_or_else(|| {
            TcpError::new("archive shard deletion requires a configured live target")
        })?;
        inventory
            .released(|| target.delete_archive_shard(&nqn))
            .map_err(TcpError::component)?;
        let archive = inventory
            .live_archive
            .as_mut()
            .ok_or_else(|| TcpError::new("archive snapshot is not open for this epoch"))?;
        if let Some(meta) = archive.shards.iter_mut().find(|meta| meta.shard == shard) {
            meta.state = ArchiveShardState::Deleted;
        }
        archive.status_revision = archive.status_revision.saturating_add(1);
        Ok(ArchiveShardDeleted { shard, request_id })
    }
}
