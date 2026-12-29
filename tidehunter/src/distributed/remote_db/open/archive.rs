//! The third stage of an open: retire the controllers of earlier epochs and size
//! the archive controllers, before any of them connects.

use super::*;
use crate::distributed::nvmeof::live_pool::LiveControllerPool;
use crate::distributed::nvmeof::live_storage::{
    FILES_PER_SUBSYSTEM, archive_shard_nqn, wal_export_name,
};
use crate::distributed::tcp::FencePrepareReport;
use crate::distributed::tcp::live_archive::{ArchiveOpenPlan, plan_archive_open};
use std::collections::BTreeSet;

/// The controller NQNs this open expects to keep: each endpoint's new-epoch
/// current-generation NQN plus its new-epoch archive shard NQNs. Also returns
/// the database/partition NQN scope prefixes used to keep other databases out
/// of retirement.
pub(in crate::distributed::remote_db) fn expected_controller_nqns(
    database: [u8; 16],
    endpoints: &[RemoteEndpoint],
    reports: &[FencePrepareReport],
    epoch: u64,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut expected = BTreeSet::new();
    let mut scope_prefixes = BTreeSet::new();
    for (endpoint, report) in endpoints.iter().zip(reports) {
        let partition = endpoint.partition;
        scope_prefixes.insert(format!(
            "nqn.2026-01.local.tidehunter:{}",
            crate::distributed::tcp::host::identity::subsystem_scope(&database, partition)
        ));
        expected.insert(wal_export_name(FILES_PER_SUBSYSTEM, database, partition, epoch, 0).nqn);
        let archive_shards = report.archive_owner_files.div_ceil(FILES_PER_SUBSYSTEM);
        for shard in 0..archive_shards {
            expected.insert(archive_shard_nqn(
                database,
                partition,
                epoch,
                u32::try_from(shard).unwrap_or(u32::MAX),
            ));
        }
    }
    (expected, scope_prefixes)
}

/// The archive controllers of this open, and what the rest of the open takes
/// from their sizing.
pub(super) struct Archives {
    /// One per owner, in endpoint order.
    pub(super) plans: Vec<ArchiveOpenPlan>,
    /// Whether the owners export over NVMe/TCP.
    pub(super) nvme_tcp: bool,
    /// First WAL offset past what the writer's controllers can name.
    pub(super) controller_end: u64,
}

/// Returns `config` with the read grants the plans need.
pub(super) fn plan_archives(
    config: RemoteDatabaseConfig,
    pool: &LiveControllerPool,
    clients: &mut [Client],
    reports: &[FencePrepareReport],
    epoch: u64,
    stats: &mut RecoveryStats,
) -> Result<(RemoteDatabaseConfig, Archives), LocalDbError> {
    // The archive controllers count against the same initiator device budget as
    // the live controller pool. Resolve the transport from the current exports
    // and ask the pool for its device budget: RDMA uses the device limits, TCP
    // has no MR/QP limit. Every owner is asked at once; the first fabric in
    // endpoint order sizes the budget.
    let fabrics = endpoint_map(clients, |_, client| {
        if !client.live_nvme_configured() {
            return Ok(None);
        }
        client
            .open_live_exports(epoch)
            .map_err(pending_read::transport_error)?;
        Ok(client.live_fabric())
    })?;
    let mut archive_budget = None;
    let mut nvme_tcp = false;
    if let Some((transport, address, service)) = fabrics.into_iter().flatten().next() {
        nvme_tcp = transport == crate::distributed::nvmeof::NvmeofTransport::Tcp;
        archive_budget = pool
            .resource_budget(transport, (&address, service))
            .map_err(|error| LocalDbError::with_kind(error.kind(), error.to_string()))?;
    }
    // The owner removes previous-epoch archive subsystems and the previous
    // generation's current subsystem at open even if a coordinator controller
    // is still attached. Retire every host controller intent of this database
    // and partition whose NQN is not in the new open's expected set (this
    // epoch's current generation plus its archive shards), before any new
    // controller connects, so the old controllers stop counting against the
    // budget and are never reused. A same-NQN orphan stays adoptable.
    let (expected, scope_prefixes) =
        expected_controller_nqns(config.storage.database, &config.endpoints, reports, epoch);
    pool.retire_intents_where(|nqn| {
        scope_prefixes.iter().any(|prefix| nqn.starts_with(prefix)) && !expected.contains(nqn)
    })
    .map_err(|error| LocalDbError::with_kind(error.kind(), error.to_string()))?;
    let plans = plan_archive_open(
        reports,
        &config.live_nvme,
        archive_budget,
        crate::parallelism::available(),
    )
    .map_err(|error| LocalDbError::with_kind(std::io::ErrorKind::OutOfMemory, error.to_string()))?;
    stats.archive_geometry = plans.first().map(|plan| plan.geometry);
    if let Some(plan) = plans.first() {
        eprintln!(
            "live archive geometry: io_queues={} queue_size={}",
            plan.geometry.io_queues, plan.geometry.queue_size,
        );
    }
    let controller_end = plans.first().map_or(u64::MAX, |plan| {
        plan.writer_subsystems
            .saturating_mul(FILES_PER_SUBSYSTEM)
            .saturating_mul(config.storage.wal_file_bytes)
    });
    // A grant caches one subsystem: each archive shard, and each current shard
    // this generation can grow to. `read_grants_per_owner` is a wish; a
    // database that needs more gets it, within the allowance. One more than the
    // cap fills: the unretired files need not start at a subsystem boundary.
    let current_shards =
        crate::distributed::nvmeof::MAX_UNRETIRED_FILES_PER_OWNER.div_ceil(FILES_PER_SUBSYSTEM) + 1;
    let needed = plans
        .iter()
        .zip(reports)
        .map(|(plan, report)| {
            u64::from(plan.archive_shards)
                + u64::from(report.current_controllers).max(current_shards)
        })
        .max()
        .unwrap_or(0);
    let config = config.with_read_grants(usize::try_from(needed).unwrap_or(usize::MAX))?;
    let clients = config.endpoints.len() * RemoteDatabaseConfig::READ_CONNECTIONS_PER_OWNER;
    pool.raise_capacity(clients.saturating_mul(config.read_grants_per_owner.saturating_add(1)));
    let archived = reports
        .iter()
        .map(|report| report.archive_owner_files)
        .sum();
    pending_read::warn_low_fd_limit(archived, reports.len());
    Ok((
        config,
        Archives {
            plans,
            nvme_tcp,
            controller_end,
        },
    ))
}
