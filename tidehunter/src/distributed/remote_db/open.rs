//! Opening a remote database: fence every owner, recover the index, start the
//! write workers and the read service. Each stage is a child module.

use super::*;
use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;

pub(super) mod archive;
mod connect;
mod fence;
mod recover;
mod serve;
pub(super) mod settings;
mod workers;

use fence::Fenced;
use settings::write_effective_settings;

/// The module parameter that `open` warns about when it is off.
pub(super) const NVME_TCP_WQ_UNBOUND: &str = "/sys/module/nvme_tcp/parameters/wq_unbound";

/// The warning for an NVMe/TCP host whose `wq_unbound` reads off. `None` when it
/// is on, and on a kernel without the parameter.
pub(super) fn bound_nvme_tcp_warning(wq_unbound: std::io::Result<String>) -> Option<&'static str> {
    (wq_unbound.ok()?.trim_end() == "N").then_some(
        "warning: nvme_tcp runs with wq_unbound=N, its I/O worker starves beside busy callers; \
         set the module option wq_unbound=1 before the first connection",
    )
}

/// The checks that need neither the authority directory nor an owner.
fn preflight(path: &Path, config: &RemoteDatabaseConfig) -> Result<(), LocalDbError> {
    if let Some(error) = crate::distributed::sys::route_unavailable() {
        return Err(LocalDbError::new(error));
    }
    config.validate()?;
    // Refuse a removed committed-witness ledger before any open side effect
    // (directory creation, drop completion or owner provisioning).
    durable_cut::reject_commit_ledgers(path)?;
    durable_cut::CutRecord::probe_format(path)?;
    // The request belongs to the process: a close and reopen of this database
    // keeps it. An enabled request that cannot start fails the open.
    if config.cpu_dma_latency {
        crate::distributed::pm_qos::hold_process_request()?;
    }
    // The leased value route carries whole owner frames, not native compressed
    // batches. A request must not silently write raw data.
    if let Some(report) = config.index.unsupported_report(&path.display().to_string()) {
        return Err(LocalDbError::with_kind(
            std::io::ErrorKind::InvalidInput,
            report,
        ));
    }
    Ok(())
}

impl RemoteDatabase {
    pub fn open(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_with(path, shape, config, metrics, OpenHooks::default())
    }

    /// The stages run in the order a restart relies on: nothing serves before
    /// every owner is fenced, the index is recovered and the new generation is
    /// durable. The declaration order of the locals is the reverse of the order
    /// a failed open releases them in: workers first, the namespace locks last.
    pub(super) fn open_inner_with(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
        mut hooks: OpenHooks,
    ) -> Result<Self, LocalDbError> {
        preflight(path, &config)?;
        // Namespace locks, native lock, pending-drop recovery and, for a new
        // path, identity provisioning on every owner. The resolved config
        // carries the provisioned database identity from here on.
        let mut config = config;
        let authority_lifecycle::OpenedAuthority {
            lock,
            path,
            mut manifest,
            namespace: _namespace,
            shape,
            exposed: keyspaces,
        } = authority_lifecycle::open_authority(path, &mut config, shape, |config, shape_yaml| {
            new_authority_manifest(config, shape_yaml)
        })?;
        // A wrong cache setting fails before any owner is fenced.
        let cache_policy = ReadCachePolicy::new(
            &config.read_cache_protected_percent,
            &config.read_cache_no_warm_key_spaces,
            &shape,
        )?;
        // Use the configured identity for comparisons, and the provisioned
        // per-database identity for actual namespace grants and connections.
        authority_lifecycle::apply_effective_initiators(&mut config);
        let config = config;
        let live_pool = connect::controller_pool(&path, &config, hooks.resource_budget())?;
        let mut live_open_guard =
            transports::LivePoolOpenGuard::new(Arc::clone(&live_pool), config.timeout);
        let live_metrics = LiveNvmeMetrics::new();
        let mut recovery_stats = RecoveryStats::default();
        let connect::Sessions {
            tls: tls_config,
            reads: read_setup,
            mut clients,
        } = connect::connect_owners(
            &config,
            &shape,
            &manifest,
            &live_pool,
            &live_metrics,
            hooks.fixture(),
        )?;
        // Names this open to the owners: the fence binds the new generation to
        // it, until another open fences a newer one.
        let holder = rand::random::<[u8; 16]>();
        let mut fenced = fence::reserve_and_fence(
            &path,
            &config,
            &mut manifest,
            &mut clients,
            holder,
            &live_metrics,
            &hooks,
        )?;
        let epoch = fenced.epoch;
        let (config, archives) =
            archive::plan_archives(config, &live_pool, &mut clients, &fenced.reports, epoch)?;
        #[cfg(test)]
        {
            recovery_stats.archive_geometry = archives.plans.first().map(|plan| plan.geometry);
        }
        // Recovery is permitted only AFTER every registered node was fenced.
        // Unavailable RF1 nodes stop recovery; max observed sequence is not a
        // substitute for complete inventory or evidence of absent records.
        let recover::Recovered {
            table,
            mut cut_record,
            cut_record_changed,
            partitions,
        } = recover::recover(
            &path,
            &shape,
            &config,
            metrics,
            &mut fenced,
            &mut clients,
            &archives.plans,
            &mut recovery_stats,
            &hooks,
        )?;
        // One thread per database retires a queue a resume detached. It starts
        // before the workers so no resume can find the channel closed.
        let resume_reaper = crate::distributed::tcp::ResumeReaper::start(config.endpoints.len())
            .map_err(io_error)?;
        let share_archive = workers::archive_sharing(&clients, &archives.plans);
        let workers::Writers {
            workers,
            failed,
            first_failure,
            completion,
        } = workers::start_workers(&config, epoch, clients, &table, &resume_reaper)?;
        let reads = workers::start_reads(
            &config,
            epoch,
            read_setup,
            share_archive,
            archives.nvme_tcp,
            first_failure.clone(),
        )?;
        hooks.after_read_setup()?;
        // The truncation decided above and the tracked epoch are durable before
        // any caller can observe this epoch: a discarded batch never returns.
        if cut_record_changed && let Some(record) = &cut_record {
            record.persist(&path)?;
        }
        durable_cut::clear_confirmed_mark(&path);
        hooks.after_cut_record()?;
        fencing_generations::mark_served(&mut manifest, epoch)?;
        // Before serving, gate DropCells and the hybrid index: a binary of an
        // older format refuses this authority.
        manifest.format = fencing_generations::AUTHORITY_FORMAT;
        persist_manifest(&path, &manifest)?;
        hooks.after_served()?;
        let partition_indexes: HashMap<u32, usize, PositionHashBuilder> = config
            .endpoints
            .iter()
            .enumerate()
            .map(|(i, e)| (e.partition, i))
            .collect();
        let reads = Arc::new(reads);
        let read_cache = Arc::new(ReadCache::new_with_policy(
            config.read_cache_bytes,
            cache_policy,
        ));
        let reader = Arc::new(ValueReader::new(
            Arc::clone(&reads),
            Arc::clone(&read_cache),
            Arc::new(shape.clone()),
            table.locations().clone(),
            config.timeout,
        ));
        // The durable-cut actor starts only after offline trim maintenance
        // below: trim may rewrite the open-time record, which the actor then
        // owns.
        let durable_cut_targets = serve::durable_cut_targets(&config, &tls_config, &shape);
        // Older retained streams are seeded from the tail their owner reported
        // in the fence sweep (`owner_tails`), never from what replay read: a
        // lower value would make a generation look covered sooner and stop the
        // relocation scan short. Every owner and retained generation gets an
        // entry (see `stream_positions`), so a missing entry always means "no
        // proof".
        let Fenced {
            served_retained,
            histories,
            unused_generations,
            owner_tails,
            owner_statuses,
            ..
        } = fenced;
        let positions = seed_positions(&partitions, &served_retained, &owner_tails)?;
        let callback_starts = callback_starts::load(
            &manifest.callback_starts,
            config.storage.wal_file_bytes,
            &partitions,
            &histories,
            epoch,
        )?;
        callback_starts::publish_retired_starts(table.locations(), &callback_starts, &manifest);
        // One dedicated holder check session per owner. It is opened like the
        // durable-cut poller's (a plain session over the epoch-1 inventory the
        // owner registered with), and its handshake is interruptible by the
        // watch's stop wake.
        let watch_targets = holder_watch::targets(&config, &tls_config, &shape);
        let core = write_core::core::WriteCore::new(write_core::core::OpenState {
            clients: workers,
            reads,
            read_cache,
            controller_window: archives.controller_window,
            live_pool: Some(live_pool),
            live_metrics: Some(live_metrics),
            config,
            shape,
            path,
            epoch,
            table,
            partition_indexes,
            publisher: write_core::core::PublisherState {
                positions,
                callback_starts,
                published_next: hooks
                    .first_sequence()
                    .filter(|&(first, _)| first == epoch)
                    .map_or(0, |(_, sequence)| sequence),
                manifest,
                retained_epochs: histories
                    .into_iter()
                    .map(|mut epochs| {
                        epochs.push(epoch);
                        epochs
                    })
                    .collect(),
            },
            concurrent_failure: failed,
            first_failure,
            recovery: recovery_stats,
        })?;
        completion.bind(&core);
        // Every owner answers that this open holds the generation before the
        // database accepts a write. Each write worker's client reads its owner's
        // takeover flag, so nothing runs on the submission path.
        let holder_watch = holder_watch::HolderWatch::start(
            watch_targets,
            epoch,
            holder,
            core.clone(),
            #[cfg(test)]
            hooks.check_hook.take(),
        )?;
        for (owner, worker) in core.clients.iter().enumerate() {
            worker
                .client
                .lock()
                .set_superseded_flag(holder_watch.superseded(owner));
        }
        let database = Self {
            core,
            keyspaces,
            reader,
            holder_watch,
            resume_reaper,
            _lock: lock,
        };
        // Offline fencing-generation maintenance: no handle escaped, no write
        // was admitted and the durable-cut actor has not started.
        fencing_generations::maintain(
            &database.core,
            &mut cut_record,
            #[cfg(test)]
            hooks.trim_crash(),
        )?;
        let cut = durable_cut::DurableCut::start(
            epoch,
            durable_cut_targets,
            Some(Arc::clone(&database.core.publisher.shared)),
        )?;
        database
            .core
            .durable_cut
            .set(cut)
            .map_err(|_| LocalDbError::new("durable cut actor already attached"))?;
        // Before any caller can observe the database.
        serve::write_settings(&database, &owner_statuses)?;
        // No write is admitted before every owner's write controller is
        // connected (`Client::connect_write_queue`).
        let connects = (0..database.core.clients.len())
            .map(|owner| {
                database
                    .core
                    .start_owner_control(owner, move |client| client.connect_write_queue(epoch))
            })
            .collect::<Result<Vec<_>, _>>()?;
        for connect in connects {
            receive(connect)?;
        }
        database.core.table.start_flat_promotion()?;
        fencing_generations::trim_unused(&database.core, &unused_generations);
        live_open_guard.disarm();
        Ok(database)
    }
}
