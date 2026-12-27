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
    u64,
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
    #[cfg(test)] crash: Option<super::fencing_generations::TrimCrash>,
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
        retire_owner_generation(
            core,
            *node,
            generation,
            files,
            bytes,
            #[cfg(test)]
            crash,
        )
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
    #[cfg(test)] crash: Option<super::fencing_generations::TrimCrash>,
) -> Result<ArchiveRetirement, LocalDbError> {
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
    // Drop victims the owner already reports Removed before sending a new
    // retirement request: a retry after a partial failure must not fail on an
    // already-removed victim.
    let (states, _, _) = poll_status_now(&client, epoch, generation, deadline)?;
    archived_files
        .retain(|&file| states.get(&(generation, file)) != Some(&ArchiveRetirementState::Removed));
    if archived_files.is_empty() {
        return Ok(ArchiveRetirement::Done);
    }
    let mut chunks = Vec::new();
    let chunk_files = archived_files.clone();
    for chunk in chunk_files.chunks(RETIRE_CHUNK) {
        let request_id = next_request_id();
        let victims: Vec<ArchiveRetirementVictim> = chunk
            .iter()
            .map(|&file| ArchiveRetirementVictim {
                generation,
                file_index: file,
            })
            .collect();
        let mut pending = victims.clone();
        let mut accepted_victims = Vec::new();
        loop {
            if Instant::now() >= deadline {
                return Err(LocalDbError::new(
                    "archive retirement durable root timed out",
                ));
            }
            let result = client.lock().retire_archive_files(
                epoch,
                request_id,
                pending.clone(),
                proofs_for(&pending, bytes),
            );
            let accepted = match result {
                Ok(accepted) => accepted,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    // Some identities have no archive state left (already
                    // cleaned up after an owner restart). Retire the rest one
                    // by one so the archived ones still get a durable root.
                    let mut remaining = Vec::new();
                    for victim in pending {
                        match client.lock().retire_archive_files(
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
                                archived_files.retain(|&file| file != victim.file_index);
                            }
                            Err(error) => return Err(transport_error(error)),
                        }
                    }
                    pending = remaining;
                    if pending.is_empty() {
                        break;
                    }
                    let busy_files: Vec<u64> =
                        pending.iter().map(|victim| victim.file_index).collect();
                    let offsets = super::super::tcp::live_read::WalFileOffsets::from_file_indices(
                        &busy_files,
                        bytes,
                    );
                    if !core
                        .reads
                        .evict_retirement_grants(node, generation, &offsets)
                    {
                        return Err(LocalDbError::new(
                            "archive retirement could not detach read lanes",
                        ));
                    }
                    continue;
                }
                Err(error) => return Err(transport_error(error)),
            };
            if accepted.durable_root && accepted.state == ArchiveRetirementPhase::PendingDetach {
                accepted_victims.extend(pending.iter().copied());
                break;
            }
            let (states, _, _) = poll_status_now(&client, epoch, generation, deadline)?;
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
            let offsets =
                super::super::tcp::live_read::WalFileOffsets::from_file_indices(&busy_files, bytes);
            if !core
                .reads
                .evict_retirement_grants(node, generation, &offsets)
            {
                return Err(LocalDbError::new(
                    "archive retirement could not detach read lanes",
                ));
            }
        }
        if !accepted_victims.is_empty() {
            chunks.push((request_id, accepted_victims));
        }
    }
    #[cfg(test)]
    if crash == Some(super::fencing_generations::TrimCrash::AfterArchiveRetireRequest) {
        return Err(super::fencing_generations::injected(
            core,
            "after archive retire request",
        ));
    }
    let offsets =
        super::super::tcp::live_read::WalFileOffsets::from_file_indices(&archived_files, bytes);
    if !core
        .reads
        .evict_retirement_grants(node, generation, &offsets)
    {
        return Err(LocalDbError::new(
            "archive retirement could not detach read lanes",
        ));
    }
    // A budget of its own: a slow durable root must not leave the owner
    // without its acknowledgement.
    let deadline = Instant::now() + core.config.timeout;
    #[cfg(test)]
    let deadline = match crash {
        Some(super::fencing_generations::TrimCrash::ArchiveAckTimeout) => Instant::now(),
        _ => deadline,
    };
    #[cfg(test)]
    match crash {
        Some(super::fencing_generations::TrimCrash::StallBeforeArchiveAck) => {
            let stall = super::fencing_generations::ACK_STALL.lock().unwrap().take();
            if let Some((entered, resume)) = stall {
                entered.send(()).unwrap();
                resume.recv().unwrap();
            }
        }
        Some(super::fencing_generations::TrimCrash::AfterPartialArchiveAck) => {
            if node == 0
                && let Some((request_id, victims)) = chunks.first()
            {
                assert!(victims.len() > 1, "premise: a file stays unacknowledged");
                let first = (victims[0].generation, victims[0].file_index);
                let acked = client
                    .lock()
                    .ack_archive_retirement(epoch, *request_id, vec![first], map_revision)
                    .map_err(transport_error)?;
                assert_eq!(
                    acked.identities,
                    [first],
                    "premise: one file is acknowledged"
                );
            }
            return Err(super::fencing_generations::injected(
                core,
                "after a partial archive acknowledgement",
            ));
        }
        _ => {}
    }
    for (request_id, victims) in &chunks {
        let mut pending: Vec<(u64, u64)> = victims
            .iter()
            .map(|victim| (victim.generation, victim.file_index))
            .collect();
        loop {
            if Instant::now() >= deadline {
                // No request is in flight here, and nothing was unlinked
                // without a durable root: leave the rest for a later open.
                eprintln!(
                    "owner {} has not acknowledged the archive retirement of generation {generation}: deferred to a later open",
                    core.config.endpoints[node].partition
                );
                return Ok(ArchiveRetirement::Deferred);
            }
            let result = client.lock().ack_archive_retirement(
                epoch,
                *request_id,
                pending.clone(),
                map_revision,
            );
            let acked = match result {
                Ok(acked) => acked,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    // Some identities have no archive state left. Ack them one
                    // by one so the archived ones retire and the rest take the
                    // non-archive trim path.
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
                    let offsets = super::super::tcp::live_read::WalFileOffsets::from_file_indices(
                        &busy_files,
                        bytes,
                    );
                    if !core
                        .reads
                        .evict_retirement_grants(node, generation, &offsets)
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
            let offsets =
                super::super::tcp::live_read::WalFileOffsets::from_file_indices(&busy_files, bytes);
            if !core
                .reads
                .evict_retirement_grants(node, generation, &offsets)
            {
                return Err(LocalDbError::new(
                    "archive retirement could not detach read lanes",
                ));
            }
        }
    }
    // Every file is acknowledged: a last acknowledgement that used up its
    // budget must not fail the confirmation before it is asked for.
    let deadline = Instant::now() + core.config.timeout;
    let (states, shards, _) = wait_removed(&client, epoch, generation, &archived_files, deadline)?;
    #[cfg(test)]
    if crash == Some(super::fencing_generations::TrimCrash::BeforeArchiveShardDelete) {
        return Err(super::fencing_generations::injected(
            core,
            "before the archive shard delete",
        ));
    }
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
    Ok(ArchiveRetirement::Done)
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
