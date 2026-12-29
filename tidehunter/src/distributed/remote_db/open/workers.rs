//! The fifth stage of an open: one write worker per owner stream, then the read
//! service over the prepared read sessions.

use super::*;
use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;
use crate::distributed::tcp::live_archive::ArchiveOpenPlan;

/// The write workers and what the engine shares with them.
pub(super) struct Writers {
    pub(super) workers: Vec<ClientWorker>,
    pub(super) failed: Arc<std::sync::atomic::AtomicBool>,
    pub(super) first_failure: Arc<std::sync::OnceLock<FirstFailure>>,
    pub(super) completion: Arc<write_core::completion::CoreCompletion>,
}

/// The workers take the write sessions: nothing else talks to the owners on
/// them afterwards.
pub(super) fn start_workers(
    config: &RemoteDatabaseConfig,
    epoch: u64,
    clients: Vec<Client>,
    table: &HybridTable,
    resume_reaper: &crate::distributed::tcp::ResumeReaper,
) -> Result<Writers, LocalDbError> {
    let resume_sender = resume_reaper.sender();
    let resume_writes = config.resume_transient_writes;
    let mut workers = Vec::new();
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let first_failure = Arc::new(std::sync::OnceLock::new());
    let owner_window = concurrent::WriteBounds::new(config, clients.len()).share;
    let completion = Arc::new(write_core::completion::CoreCompletion::unbound());
    // The per-stream extent queue spans one snapshot interval: the drain runs
    // once per real store, so the queue must hold every extent the interval can
    // allocate. 4 KiB is the smallest owner frame.
    let allocation_queue_capacity = allocation_capacity(
        table.config().snapshot_written_bytes,
        4096,
        config.max_pending_batches.max(owner_window),
    );
    for mut client in clients {
        let partition = config.endpoints[workers.len()].partition;
        client.set_resume_writes(resume_writes, resume_sender.clone());
        let worker = ClientWorker::start(
            client,
            config
                .max_pending_batches
                .max(config.effective_owner_append_occupancy()),
            failed.clone(),
            WorkerDiagnostics {
                timeout: config.timeout,
                first_failure: first_failure.clone(),
                partition,
                policy: WorkerPolicy::new(
                    config.partition_config(epoch, partition),
                    owner_window,
                    config.effective_owner_append_occupancy(),
                    config.leased_seal_policy(),
                )?,
                submit_hook: SubmitHook::default(),
            },
            completion.clone(),
            table.allocation().clone(),
            u32::try_from(workers.len())
                .map_err(|_| LocalDbError::new("more owner streams than a u32 can index"))?,
            epoch,
            allocation_queue_capacity,
        )
        .map_err(LocalDbError::component)?;
        workers.push(worker);
    }
    table.attach_stream_controls(StreamControls::new(
        config
            .endpoints
            .iter()
            .zip(&workers)
            .map(|(endpoint, worker)| (endpoint.partition, worker.control_handle()))
            .collect(),
    ));
    Ok(Writers {
        workers,
        failed,
        first_failure,
        completion,
    })
}

/// Gives the read session of owner `index` what the owner's write session
/// opened: its archive plan and the archive map it paged. Taken before the
/// workers take the write sessions.
pub(super) fn archive_sharing<'a>(
    clients: &[Client],
    plans: &'a [ArchiveOpenPlan],
) -> impl Fn(usize, &mut Client) + 'a {
    let maps: Vec<_> = clients.iter().map(Client::shared_live_archive).collect();
    move |owner, client| {
        if let Some(plan) = plans.get(owner) {
            client.set_archive_plan(*plan);
        }
        if let Some(Some(map)) = maps.get(owner) {
            client.share_live_archive(Arc::clone(map));
        }
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the read service takes the prepared sessions and what the archive open left"
)]
pub(super) fn start_reads(
    config: &RemoteDatabaseConfig,
    epoch: u64,
    prepared: transports::ReadSetup,
    share_archive: impl Fn(usize, &mut Client),
    nvme_tcp: bool,
    metrics: &LiveNvmeMetrics,
    first_failure: Arc<std::sync::OnceLock<FirstFailure>>,
    stats: &mut RecoveryStats,
) -> Result<ReadService, LocalDbError> {
    let connection_started = Instant::now();
    let mut prepared = prepared.finish()?;
    stats.read_lane_wait_ns = elapsed(connection_started);
    stats.read_lane_setup_ns = prepared.elapsed_ns;
    stats.controller_connect_ns = metrics.controller_connect_ns();
    // After the connects of this open: the first one loads `nvme_tcp`.
    if nvme_tcp
        && let Some(warning) = bound_nvme_tcp_warning(std::fs::read_to_string(NVME_TCP_WQ_UNBOUND))
    {
        eprintln!("{warning}");
    }
    stats.created_connections += prepared.clients.len() as u64;
    let lanes_per_owner = RemoteDatabaseConfig::READ_CONNECTIONS_PER_OWNER;
    for (index, client) in prepared.clients.iter_mut().enumerate() {
        share_archive(index / lanes_per_owner, client);
    }
    ReadService::from_clients(config, epoch, prepared.clients, stats, first_failure)
}
