//! Coordinator side of archive retirement for a trimmed generation.
//!
//! The owner installs a durable retirement root before any namespace revoke.
//! The coordinator detaches every holder, acknowledges, and waits for the
//! owner to revoke the namespace, unlink the file and clear the cleanup root.
//! An empty archive shard is deleted after its controller is disconnected.

use super::fencing_generations::TrimHooks;
use super::write_core::core::WriteCore;
use crate::distributed::storage::{LocalDbError, RetireProof};
use crate::distributed::tcp::{
    ArchiveRetirementPhase, ArchiveRetirementState, ArchiveRetirementVictim, Client,
    LiveArchiveShard, TcpError,
};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const RETIRE_CHUNK: usize = 256;
const STATUS_LIMIT: u16 = 256;
/// Pause before the owner is asked again about files it did not accept, so
/// that a busy owner is not asked in a tight loop.
pub(super) const RETRY_PAUSE: Duration = Duration::from_millis(10);

fn retry_pause(deadline: Instant) {
    std::thread::sleep(RETRY_PAUSE.min(deadline.saturating_duration_since(Instant::now())));
}

type RetirementStatus = (
    BTreeMap<(u64, u64), ArchiveRetirementState>,
    Vec<LiveArchiveShard>,
    u64,
);

static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

fn next_request_id() -> u64 {
    NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed)
}

pub(super) fn transport_error(error: TcpError) -> LocalDbError {
    LocalDbError::with_kind(error.kind(), error.to_string())
}

fn proofs_for(victims: &[ArchiveRetirementVictim], bytes: u64) -> Vec<RetireProof> {
    victims
        .iter()
        .map(|victim| RetireProof {
            file_start: victim.file_index.saturating_mul(bytes),
            inode: None,
            seal_generation: None,
        })
        .collect()
}

/// What a retirement reached inside its time budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ArchiveRetirement {
    Done,
    /// An owner has not confirmed every file. Its durable retirement root
    /// names them, so the trim of a later open unlinks what is left.
    Deferred,
}

/// Retire every archived file of `generation` on every owner that holds it.
/// Returns `Done` when the generation is not archived.
pub(super) fn retire_archived_generation(
    core: &WriteCore,
    generation: u64,
    hooks: TrimHooks,
) -> Result<ArchiveRetirement, LocalDbError> {
    let epoch = core.epoch;
    let bytes = core.config.storage.wal_file_bytes;
    let mut owners: Vec<(usize, Vec<u64>)> = Vec::new();
    for (node, worker) in core.clients.iter().enumerate() {
        let client = worker.client.lock();
        let Some(archive) = client.live_archive(epoch) else {
            continue;
        };
        let files: Vec<u64> = archive
            .entries()
            .filter(|(key, _)| key.0 == generation)
            .map(|(key, _)| key.1)
            .collect();
        if !files.is_empty() {
            owners.push((node, files));
        }
    }
    // One thread per owner: each waits for its own owner's roots and revokes.
    let reached = super::endpoint_map(&mut owners, |_, (node, files)| {
        retire_owner_generation(core, *node, generation, files, bytes, hooks)
    })?;
    Ok(if reached.contains(&ArchiveRetirement::Deferred) {
        ArchiveRetirement::Deferred
    } else {
        ArchiveRetirement::Done
    })
}

fn retire_owner_generation(
    core: &WriteCore,
    node: usize,
    generation: u64,
    files: &[u64],
    bytes: u64,
    hooks: TrimHooks,
) -> Result<ArchiveRetirement, LocalDbError> {
    let epoch = core.epoch;
    let deadline = Instant::now() + core.config.timeout;
    let mut owner = OwnerRetirement {
        core,
        node,
        generation,
        bytes,
        client: &core.clients[node].client,
        archived: files.to_vec(),
    };
    let map_revision = {
        let client = owner.client.lock();
        client
            .live_archive(epoch)
            .map(|archive| archive.map_revision())
            .ok_or_else(|| LocalDbError::new("archive snapshot is not open"))?
    };
    // Drop victims the owner already reports Removed before sending a new
    // retirement request: a retry after a partial failure must not fail on an
    // already-removed victim.
    let (states, _, _) = poll_status_now(owner.client, epoch, generation, deadline)?;
    owner
        .archived
        .retain(|&file| states.get(&(generation, file)) != Some(&ArchiveRetirementState::Removed));
    if owner.archived.is_empty() {
        return Ok(ArchiveRetirement::Done);
    }
    let chunks = owner.request(deadline)?;
    hooks.after_retire_request(core)?;
    owner.detach_reads(&owner.archived)?;
    // A budget of its own: a slow durable root must not leave the owner
    // without its acknowledgement.
    let deadline = hooks.ack_deadline(Instant::now() + core.config.timeout);
    hooks.before_ack(core, node, owner.client, &chunks, map_revision)?;
    if owner.acknowledge(&chunks, map_revision, deadline)? == ArchiveRetirement::Deferred {
        return Ok(ArchiveRetirement::Deferred);
    }
    // Every file is acknowledged: a last acknowledgement that used up its
    // budget must not fail the confirmation before it is asked for.
    let deadline = Instant::now() + core.config.timeout;
    let (_, shards, _) = wait_removed(owner.client, epoch, generation, &owner.archived, deadline)?;
    hooks.before_shard_delete(core)?;
    owner.delete_empty_shards(&shards)?;
    Ok(ArchiveRetirement::Done)
}

/// The retirement of one generation's archived files on one owner.
struct OwnerRetirement<'a> {
    core: &'a WriteCore,
    node: usize,
    generation: u64,
    /// Bytes per WAL file.
    bytes: u64,
    client: &'a Arc<Mutex<Client>>,
    /// Indexes of the files the owner holds archive state for. A never-archived
    /// identity is dropped here and left to the non-archive trim path.
    archived: Vec<u64>,
}

impl OwnerRetirement<'_> {
    /// Drops the coordinator's read grants on `files`.
    fn detach_reads(&self, files: &[u64]) -> Result<(), LocalDbError> {
        let offsets =
            super::super::tcp::live_read::WalFileOffsets::from_file_indices(files, self.bytes);
        if self
            .core
            .reads
            .evict_retirement_grants(self.node, self.generation, &offsets)
        {
            Ok(())
        } else {
            Err(LocalDbError::new(
                "archive retirement could not detach read lanes",
            ))
        }
    }

    /// Asks the owner for a durable retirement root over every archived file,
    /// detaching readers while it is busy. Returns the accepted requests.
    fn request(
        &mut self,
        deadline: Instant,
    ) -> Result<Vec<(u64, Vec<ArchiveRetirementVictim>)>, LocalDbError> {
        let epoch = self.core.epoch;
        let (generation, bytes) = (self.generation, self.bytes);
        let mut chunks = Vec::new();
        for chunk in self.archived.clone().chunks(RETIRE_CHUNK) {
            let request_id = next_request_id();
            let mut pending: Vec<ArchiveRetirementVictim> = chunk
                .iter()
                .map(|&file| ArchiveRetirementVictim {
                    generation,
                    file_index: file,
                })
                .collect();
            let mut accepted_victims = Vec::new();
            loop {
                if Instant::now() >= deadline {
                    return Err(LocalDbError::new(
                        "archive retirement durable root timed out",
                    ));
                }
                let result = self.client.lock().retire_archive_files(
                    epoch,
                    request_id,
                    pending.clone(),
                    proofs_for(&pending, bytes),
                );
                let accepted = match result {
                    Ok(accepted) => accepted,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        // Some identities have no archive state left (already
                        // cleaned up after an owner restart). Retire the rest
                        // one by one so the archived ones still get a durable
                        // root.
                        let mut remaining = Vec::new();
                        for victim in pending {
                            match self.client.lock().retire_archive_files(
                                epoch,
                                request_id,
                                vec![victim],
                                proofs_for(std::slice::from_ref(&victim), bytes),
                            ) {
                                Ok(accepted) => {
                                    if accepted.durable_root
                                        && accepted.state == ArchiveRetirementPhase::PendingDetach
                                    {
                                        accepted_victims.push(victim);
                                    } else {
                                        remaining.push(victim);
                                    }
                                }
                                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                                    self.archived.retain(|&file| file != victim.file_index);
                                }
                                Err(error) => return Err(transport_error(error)),
                            }
                        }
                        pending = remaining;
                        if pending.is_empty() {
                            break;
                        }
                        self.detach_pending(&pending)?;
                        retry_pause(deadline);
                        continue;
                    }
                    Err(error) => return Err(transport_error(error)),
                };
                if accepted.durable_root && accepted.state == ArchiveRetirementPhase::PendingDetach
                {
                    accepted_victims.append(&mut pending);
                    break;
                }
                let (states, _, _) = poll_status_now(self.client, epoch, generation, deadline)?;
                pending.retain(|victim| {
                    !matches!(
                        states.get(&(victim.generation, victim.file_index)),
                        Some(ArchiveRetirementState::Retiring | ArchiveRetirementState::Removed)
                    )
                });
                if pending.is_empty() {
                    break;
                }
                self.detach_pending(&pending)?;
                retry_pause(deadline);
            }
            if !accepted_victims.is_empty() {
                chunks.push((request_id, accepted_victims));
            }
        }
        Ok(chunks)
    }

    fn detach_pending(&self, pending: &[ArchiveRetirementVictim]) -> Result<(), LocalDbError> {
        let files: Vec<u64> = pending.iter().map(|victim| victim.file_index).collect();
        self.detach_reads(&files)
    }

    /// Acknowledges the accepted requests, so that the owner revokes and
    /// unlinks. `Deferred` when `deadline` passes first.
    fn acknowledge(
        &mut self,
        chunks: &[(u64, Vec<ArchiveRetirementVictim>)],
        map_revision: u64,
        deadline: Instant,
    ) -> Result<ArchiveRetirement, LocalDbError> {
        let epoch = self.core.epoch;
        for (request_id, victims) in chunks {
            let mut pending: Vec<(u64, u64)> = victims
                .iter()
                .map(|victim| (victim.generation, victim.file_index))
                .collect();
            loop {
                if Instant::now() >= deadline {
                    // No request is in flight here, and nothing was unlinked
                    // without a durable root: leave the rest for a later open.
                    eprintln!(
                        "owner {} has not acknowledged the archive retirement of generation {}: deferred to a later open",
                        self.core.config.endpoints[self.node].partition, self.generation
                    );
                    return Ok(ArchiveRetirement::Deferred);
                }
                let result = self.client.lock().ack_archive_retirement(
                    epoch,
                    *request_id,
                    pending.clone(),
                    map_revision,
                );
                match result {
                    Ok(acked) => {
                        let acked: BTreeSet<(u64, u64)> = acked.identities.into_iter().collect();
                        pending.retain(|identity| !acked.contains(identity));
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        // Some identities have no archive state left. Ack them
                        // one by one so the archived ones retire and the rest
                        // take the non-archive trim path.
                        let mut remaining = Vec::new();
                        for identity in pending {
                            match self.client.lock().ack_archive_retirement(
                                epoch,
                                *request_id,
                                vec![identity],
                                map_revision,
                            ) {
                                Ok(acked) => {
                                    if !acked.identities.contains(&identity) {
                                        remaining.push(identity);
                                    }
                                }
                                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                                    self.archived.retain(|&file| file != identity.1);
                                }
                                Err(error) => return Err(transport_error(error)),
                            }
                        }
                        pending = remaining;
                    }
                    Err(error) => return Err(transport_error(error)),
                }
                if pending.is_empty() {
                    break;
                }
                let files: Vec<u64> = pending.iter().map(|&(_, file)| file).collect();
                self.detach_reads(&files)?;
                retry_pause(deadline);
            }
        }
        Ok(ArchiveRetirement::Done)
    }

    /// Deletes the archive shards that hold no namespace any more, after their
    /// controller is disconnected.
    fn delete_empty_shards(&self, shards: &[LiveArchiveShard]) -> Result<(), LocalDbError> {
        let core = self.core;
        for shard in shards {
            if shard.live_namespaces != 0 {
                continue;
            }
            if let Some(pool) = core.live_pool.as_ref()
                && let Some(lease) = pool.cached_lease(&shard.nqn)
            {
                let teardown = super::super::tcp::controller_teardown_deadline(
                    core.config.live_nvme.connect_timeout_ms,
                );
                pool.evict_lease(&lease, teardown)
                    .map_err(|error| LocalDbError::with_kind(error.kind(), error.to_string()))?;
            }
            let request_id = next_request_id();
            self.client
                .lock()
                .delete_archive_shard(core.epoch, shard.shard, request_id)
                .map_err(transport_error)?;
        }
        Ok(())
    }
}

fn poll_status_now(
    client: &Arc<Mutex<Client>>,
    epoch: u64,
    generation: u64,
    deadline: Instant,
) -> Result<RetirementStatus, LocalDbError> {
    let mut states = BTreeMap::new();
    let mut shards = None;
    let mut after = None;
    loop {
        if Instant::now() >= deadline {
            return Err(LocalDbError::new("archive retirement status timed out"));
        }
        let reply = client
            .lock()
            .live_archive_retirement_status(epoch, true, None, after, STATUS_LIMIT)
            .map_err(transport_error)?;
        if shards.is_none() {
            shards = Some(reply.shards);
        }
        for entry in &reply.retired {
            if entry.generation == generation {
                states.insert((entry.generation, entry.file_index), entry.state);
            }
        }
        match reply.next_retired {
            Some(next) => after = Some(next),
            None => {
                return Ok((states, shards.unwrap_or_default(), reply.status_revision));
            }
        }
    }
}

fn poll_status(
    client: &Arc<Mutex<Client>>,
    epoch: u64,
    generation: u64,
    wait_after_revision: u64,
    deadline: Instant,
) -> Result<RetirementStatus, LocalDbError> {
    let mut states = BTreeMap::new();
    let mut shards = None;
    let mut after = None;
    let mut revision = wait_after_revision;
    let mut first = true;
    loop {
        if Instant::now() >= deadline {
            return Err(LocalDbError::new("archive retirement status timed out"));
        }
        let reply = if first {
            first = false;
            // A full wait hub returns a typed WouldBlock; fail this trim step
            // so the next maintain pass retries instead of re-issuing at once.
            client
                .lock()
                .wait_live_archive_retirement_status(
                    epoch,
                    true,
                    None,
                    after,
                    STATUS_LIMIT,
                    revision,
                    5_000,
                )
                .map_err(transport_error)?
        } else {
            client
                .lock()
                .live_archive_retirement_status(epoch, true, None, after, STATUS_LIMIT)
                .map_err(transport_error)?
        };
        revision = reply.status_revision;
        if shards.is_none() {
            shards = Some(reply.shards);
        }
        for entry in &reply.retired {
            if entry.generation == generation {
                states.insert((entry.generation, entry.file_index), entry.state);
            }
        }
        match reply.next_retired {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    Ok((states, shards.unwrap_or_default(), revision))
}

fn wait_removed(
    client: &Arc<Mutex<Client>>,
    epoch: u64,
    generation: u64,
    files: &[u64],
    deadline: Instant,
) -> Result<RetirementStatus, LocalDbError> {
    let mut wait_after_revision = 0;
    loop {
        let (states, shards, revision) =
            poll_status(client, epoch, generation, wait_after_revision, deadline)?;
        wait_after_revision = revision;
        let all_removed = files
            .iter()
            .all(|&file| states.get(&(generation, file)) == Some(&ArchiveRetirementState::Removed));
        if all_removed {
            return Ok((states, shards, revision));
        }
        if Instant::now() >= deadline {
            return Err(LocalDbError::new("archive retirement removal timed out"));
        }
    }
}
