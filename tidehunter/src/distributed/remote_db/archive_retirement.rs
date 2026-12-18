//! Coordinator side of archive retirement for a trimmed generation.
//!
//! The owner installs a durable retirement root before any namespace revoke.
//! The coordinator detaches every holder, acknowledges, and waits for the
//! owner to revoke the namespace, unlink the file and clear the cleanup root.
//! An empty archive shard is deleted after its controller is disconnected.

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
use std::time::Instant;

const RETIRE_CHUNK: usize = 256;
const STATUS_LIMIT: u16 = 256;

type RetirementStatus = (
    BTreeMap<(u64, u64), ArchiveRetirementState>,
    Vec<LiveArchiveShard>,
);

static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

fn next_request_id() -> u64 {
    NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed)
}

fn transport_error(error: TcpError) -> LocalDbError {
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

/// Retire every archived file of `generation` on every owner that holds it.
/// Returns `Ok(())` when the generation is not archived.
pub(super) fn retire_archived_generation(
    core: &WriteCore,
    generation: u64,
) -> Result<(), LocalDbError> {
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
    for (node, files) in owners {
        retire_owner_generation(core, node, generation, &files, bytes)?;
    }
    Ok(())
}

fn retire_owner_generation(
    core: &WriteCore,
    node: usize,
    generation: u64,
    files: &[u64],
    bytes: u64,
) -> Result<(), LocalDbError> {
    let epoch = core.epoch;
    let deadline = Instant::now() + core.config.timeout;
    let client: Arc<Mutex<Client>> = Arc::clone(&core.clients[node].client);
    // Files the owner confirms were archived. A never-archived identity is
    // dropped here and left to the non-archive trim path.
    let mut archived_files: Vec<u64> = files.to_vec();
    let map_revision = {
        let client = client.lock();
        client
            .live_archive(epoch)
            .map(|archive| archive.map_revision())
            .ok_or_else(|| LocalDbError::new("archive snapshot is not open"))?
    };
    let mut chunks = Vec::new();
    for chunk in files.chunks(RETIRE_CHUNK) {
        let request_id = next_request_id();
        let victims: Vec<ArchiveRetirementVictim> = chunk
            .iter()
            .map(|&file| ArchiveRetirementVictim {
                generation,
                file_index: file,
            })
            .collect();
        let mut pending = victims.clone();
        loop {
            if Instant::now() >= deadline {
                return Err(LocalDbError::new(
                    "archive retirement durable root timed out",
                ));
            }
            let accepted = client
                .lock()
                .retire_archive_files(
                    epoch,
                    request_id,
                    pending.clone(),
                    proofs_for(&pending, bytes),
                )
                .map_err(transport_error)?;
            if accepted.durable_root && accepted.state == ArchiveRetirementPhase::PendingDetach {
                break;
            }
            let (states, _) = poll_status(&client, epoch, generation, deadline)?;
            pending.retain(|victim| {
                !matches!(
                    states.get(&(victim.generation, victim.file_index)),
                    Some(ArchiveRetirementState::Retiring | ArchiveRetirementState::Removed)
                )
            });
            if pending.is_empty() {
                break;
            }
            let busy_files: Vec<u64> = pending.iter().map(|victim| victim.file_index).collect();
            if !core
                .reads
                .evict_retirement_grants(node, generation, &busy_files)
            {
                return Err(LocalDbError::new(
                    "archive retirement could not detach read lanes",
                ));
            }
        }
        chunks.push((request_id, victims));
    }
    if !core.reads.evict_retirement_grants(node, generation, files) {
        return Err(LocalDbError::new(
            "archive retirement could not detach read lanes",
        ));
    }
    for (request_id, victims) in &chunks {
        let mut pending: Vec<(u64, u64)> = victims
            .iter()
            .map(|victim| (victim.generation, victim.file_index))
            .collect();
        loop {
            if Instant::now() >= deadline {
                return Err(LocalDbError::new(
                    "archive retirement acknowledgement timed out",
                ));
            }
            let acked = match client.lock().ack_archive_retirement(
                epoch,
                *request_id,
                pending.clone(),
                map_revision,
            ) {
                Ok(acked) => acked,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    // Some identities were never archived. Ack them one by one
                    // so the archived ones retire and the never-archived ones
                    // take the non-archive trim path.
                    let mut remaining = Vec::new();
                    for identity in pending {
                        match client.lock().ack_archive_retirement(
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
                                archived_files.retain(|&file| file != identity.1);
                            }
                            Err(error) => return Err(transport_error(error)),
                        }
                    }
                    pending = remaining;
                    if pending.is_empty() {
                        break;
                    }
                    let busy_files: Vec<u64> = pending.iter().map(|(_, file)| *file).collect();
                    if !core
                        .reads
                        .evict_retirement_grants(node, generation, &busy_files)
                    {
                        return Err(LocalDbError::new(
                            "archive retirement could not detach read lanes",
                        ));
                    }
                    continue;
                }
                Err(error) => return Err(transport_error(error)),
            };
            let acked_set: BTreeSet<(u64, u64)> = acked.identities.iter().copied().collect();
            pending.retain(|identity| !acked_set.contains(identity));
            if pending.is_empty() {
                break;
            }
            let busy_files: Vec<u64> = pending.iter().map(|(_, file)| *file).collect();
            if !core
                .reads
                .evict_retirement_grants(node, generation, &busy_files)
            {
                return Err(LocalDbError::new(
                    "archive retirement could not detach read lanes",
                ));
            }
        }
    }
    let (states, shards) = wait_removed(&client, epoch, generation, &archived_files, deadline)?;
    for shard in &shards {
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
        client
            .lock()
            .delete_archive_shard(epoch, shard.shard, request_id)
            .map_err(transport_error)?;
    }
    let _ = states;
    Ok(())
}

fn poll_status(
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
            None => break,
        }
    }
    Ok((states, shards.unwrap_or_default()))
}

fn wait_removed(
    client: &Arc<Mutex<Client>>,
    epoch: u64,
    generation: u64,
    files: &[u64],
    deadline: Instant,
) -> Result<RetirementStatus, LocalDbError> {
    loop {
        let (states, shards) = poll_status(client, epoch, generation, deadline)?;
        let all_removed = files
            .iter()
            .all(|&file| states.get(&(generation, file)) == Some(&ArchiveRetirementState::Removed));
        if all_removed {
            return Ok((states, shards));
        }
        if Instant::now() >= deadline {
            return Err(LocalDbError::new("archive retirement removal timed out"));
        }
    }
}
