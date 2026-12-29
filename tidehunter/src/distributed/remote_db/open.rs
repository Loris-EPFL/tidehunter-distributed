//! Opening a remote database: fence every owner, recover the index, start the
//! write workers and the read service.

use super::*;

pub(super) mod settings;
use settings::write_effective_settings;

/// The controller NQNs this open expects to keep: each endpoint's new-epoch
/// current-generation NQN plus its new-epoch archive shard NQNs. Also returns
/// the database/partition NQN scope prefixes used to keep other databases out
/// of retirement.
pub(crate) fn expected_controller_nqns(
    database: [u8; 16],
    endpoints: &[RemoteEndpoint],
    reports: &[crate::distributed::tcp::FencePrepareReport],
    epoch: u64,
) -> (
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
) {
    let mut expected = std::collections::BTreeSet::new();
    let mut scope_prefixes = std::collections::BTreeSet::new();
    for (endpoint, report) in endpoints.iter().zip(reports) {
        let partition = endpoint.partition;
        scope_prefixes.insert(format!(
            "nqn.2026-01.local.tidehunter:{}",
            crate::distributed::tcp::host::identity::subsystem_scope(&database, partition)
        ));
        expected.insert(
            crate::distributed::nvmeof::live_storage::wal_export_name(
                crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM,
                database,
                partition,
                epoch,
                0,
            )
            .nqn,
        );
        let archive_shards = report
            .archive_owner_files
            .div_ceil(crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM);
        for shard in 0..archive_shards {
            expected.insert(crate::distributed::nvmeof::live_storage::archive_shard_nqn(
                database,
                partition,
                epoch,
                u32::try_from(shard).unwrap_or(u32::MAX),
            ));
        }
    }
    (expected, scope_prefixes)
}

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

impl RemoteDatabase {
    pub fn open(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
    ) -> Result<Self, LocalDbError> {
        Self::open_inner_with(path, shape, config, metrics, OpenHooks::default())
    }

    pub(super) fn open_inner_with(
        path: &Path,
        shape: &KeyShape,
        config: RemoteDatabaseConfig,
        metrics: Arc<Metrics>,
        mut hooks: OpenHooks,
    ) -> Result<Self, LocalDbError> {
        if let Some(error) = crate::distributed::sys::route_unavailable() {
            return Err(LocalDbError::new(error));
        }
        config.validate()?;
        // Refuse a removed committed-witness ledger before any open side
        // effect (directory creation, drop completion or owner provisioning).
        durable_cut::reject_commit_ledgers(path)?;
        durable_cut::CutRecord::probe_format(path)?;
        // The request belongs to the process: a close and reopen of this
        // database keeps it. An enabled request that cannot start fails the open.
        if config.cpu_dma_latency {
            crate::distributed::pm_qos::hold_process_request()?;
        }
        // The leased value route carries whole owner frames, not native
        // compressed batches. A request must not silently write raw data.
        if let Some(report) = config.index.unsupported_report(&path.display().to_string()) {
            return Err(LocalDbError::with_kind(
                std::io::ErrorKind::InvalidInput,
                report,
            ));
        }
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
        // Use the configured identity for comparisons, and the provisioned
        // per-database identity for actual namespace grants and connections.
        authority_lifecycle::apply_effective_initiators(&mut config);
        let config = config;
        let live_pool = {
            // The keep-alive fits the resume budget of this configuration, so
            // a target still holding the old controller expires inside it.
            let registry =
                crate::distributed::nvmeof::live_connect::LiveConnectionRegistry::open_with_keep_alive(
                    &path.join("live-nvme-connections"),
                    crate::distributed::nvmeof::live_connect::RegistryMode::Adopt,
                    crate::distributed::nvmeof::live_connect::keep_alive_tmo(config.live_nvme.io_timeout_ms),
                    crate::distributed::tcp::live_archive::archive_queue_floor(
                        &config.live_nvme,
                        crate::parallelism::available(),
                    ),
                )
                .map_err(|error| {
                    LocalDbError::with_kind(error.kind(), format!("connection registry: {error}"))
                })?;
            let clients = config
                .endpoints
                .len()
                .checked_mul(RemoteDatabaseConfig::READ_CONNECTIONS_PER_OWNER)
                .ok_or_else(|| LocalDbError::new("live client capacity overflow"))?;
            let controllers = clients
                .checked_mul(config.read_grants_per_owner + 1)
                .ok_or_else(|| LocalDbError::new("live controller capacity overflow"))?;
            Some(Arc::new(
                crate::distributed::nvmeof::live_pool::LiveControllerPool::with_resource_budget(
                    registry,
                    controllers,
                    clients,
                    hooks.resource_budget(),
                )
                .map_err(|error| {
                    LocalDbError::with_kind(error.kind(), format!("controller pool: {error}"))
                })?,
            ))
        };
        let mut live_open_guard = live_pool
            .as_ref()
            .map(|pool| transports::LivePoolOpenGuard::new(pool.clone(), config.timeout));
        let live_metrics = Some(crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics::new());
        let mut recovery_stats = RecoveryStats::default();
        let tls_started = Instant::now();
        let tls_config = config.tls.client_config_with_identity().map_err(|error| {
            LocalDbError::with_kind(error.kind(), format!("TLS client config: {error}"))
        })?;
        recovery_stats.tls_config_ns = elapsed(tls_started);
        // Read transports prepare concurrently, but own no authority/index and
        // cannot issue reads until every node is fenced and recovery completes.
        let read_setup = transports::ReadSetup::start(
            config.clone(),
            shape.clone(),
            tls_config.clone(),
            live_pool.clone(),
            live_metrics.clone(),
            hooks.fixture(),
        )?;
        let connected = transports::connect(
            &config,
            &shape,
            &tls_config,
            1,
            live_pool.clone(),
            live_metrics.clone(),
            hooks.fixture(),
        )?;
        recovery_stats.connection_setup_ns = connected.elapsed_ns;
        recovery_stats.created_connections = connected.clients.len() as u64;
        let mut clients = connected.clients;
        for client in &clients {
            let status = client.connected_status();
            fencing_generations::check_owner_status(status.partition.partition, status, &manifest)?;
            recovery_stats.add_connection(client.connect_profile());
        }
        // The one place the stream bound is enforced before anything is
        // persisted: a reservation that would take `owners x (retained + 1)
        // past the control-region bound is refused here, with the manifest
        // untouched and no owner fenced. Trimming first is not possible: an
        // owner trim is fenced by the reserved generation itself. The soft
        // pressure signal after open is what keeps databases from getting here.
        // Only generations that served get a stream (see `seed_positions`), so
        // any number of failed opens leaves the bound alone.
        check_stream_bound(
            config.endpoints.len(),
            fencing_generations::served_below(&manifest, manifest.next_generation).len(),
        )?;
        // One durable replacement drops a previous reservation, appends
        // Reserved(g) and advances the never-reused counter before ANY owner
        // may activate g. The next successful open trims what a failed one
        // left on owners.
        let epoch = fencing_generations::reserve(&mut manifest, config.storage.database)?;
        persist_manifest(&path, &manifest, CoordinatorIoCategory::Open)?;
        hooks.after_reservation()?;
        // The stored fronts say where an owner may start scanning an unsealed
        // stream and what that scan must reach; the table open reuses them.
        let region = HybridRegionStore::read(&path.join(CONTROL_REGION_FILE))?;
        let fencing_started = Instant::now();
        // The authority's served retained generations: the streams this open
        // loads and replays, and one recovery entry per served epoch.
        let served_retained = fencing_generations::served_below(&manifest, epoch);
        // Normal opens fence all endpoints concurrently, after the inactive
        // durable reservation.
        let fence_count = hooks.fence_count(clients.len());
        let fenced = endpoint_map(&mut clients[..fence_count], |node, client| {
            let partition = config.endpoints[node].partition;
            let starts = region
                .iter()
                .flat_map(|region| &region.streams)
                .filter(|front| front.partition == partition)
                .map(|front| {
                    let start = ScanStart {
                        replay_from: front.replay_from,
                        synced_end: front.synced_end,
                    };
                    (front.generation, start)
                })
                .collect();
            let status = client.fence_to(epoch, starts).map_err(|error| {
                LocalDbError::with_kind(error.kind(), format!("fence: {error}"))
            })?;
            if !status.healthy
                || status.active_epoch != Some(epoch)
                || status.highest_fenced_generation != epoch
            {
                return Err(LocalDbError::new(
                    "node did not establish the complete fenced inventory",
                ));
            }
            // One frozen sweep of the complete ledger; no partial sweep is used.
            let entries = client
                .inventory_sweep(status.incarnation, status.inventory_revision)
                .map_err(|error| {
                    LocalDbError::with_kind(error.kind(), format!("inventory sweep: {error}"))
                })?;
            let (history, unused) =
                fencing_generations::owner_history(partition, &entries, &manifest, epoch)?;
            // The tail of each retained older stream is what its owner reports;
            // nothing is derived from replay (see `seed_positions`).
            let tails: Vec<OwnerTail> = entries
                .iter()
                .filter(|entry| history.contains(&entry.generation))
                .map(|entry| OwnerTail {
                    partition,
                    generation: entry.generation,
                    durable_end: entry.durable_end,
                    // Every older generation was fenced before this sweep, so its
                    // reported tail is final: Sealed and Abandoned are complete.
                    complete: matches!(
                        entry.state,
                        OwnerGenerationState::Sealed | OwnerGenerationState::Abandoned
                    ),
                })
                .collect();
            if let Some(metrics) = &live_metrics {
                metrics.record_fence(
                    crate::distributed::nvmeof::live_metrics::LiveFenceEvidence {
                        partition: config.endpoints[node].partition,
                        authority_epoch: epoch,
                        target: client
                            .live_target_stats()
                            .map_err(LocalDbError::component)?,
                    },
                );
            }
            let report = status.fence_prepare.clone();
            Ok((history, unused, tails, (report, status)))
        })?;
        let mut histories = Vec::with_capacity(fenced.len());
        let mut unused_generations = Vec::with_capacity(fenced.len());
        let mut owner_tails = Vec::new();
        let mut fence_reports = Vec::with_capacity(fenced.len());
        let mut owner_statuses = Vec::with_capacity(fenced.len());
        for (history, unused, tails, (report, served_status)) in fenced {
            histories.push(history);
            unused_generations.push(unused);
            owner_tails.extend(tails);
            fence_reports.push(report);
            owner_statuses.push(served_status);
        }
        hooks.after_fences()?;
        // The fence prepare reports size the archive shards and gate the
        // coordinator's initiator MR/QP budget before any archive configfs
        // object is created. CPU queue count is a soft preference.
        let reports: Vec<crate::distributed::tcp::FencePrepareReport> = fence_reports
            .into_iter()
            .map(|report| {
                report
                    .map(|report| *report)
                    .ok_or_else(|| LocalDbError::new("fence reply missing archive prepare report"))
            })
            .collect::<Result<_, _>>()?;
        // The archive controllers count against the same initiator device
        // budget as the live controller pool. Resolve the transport from the
        // current exports and ask the pool for its device budget: RDMA uses
        // the device limits, TCP has no MR/QP limit.
        let mut archive_budget = None;
        let mut nvme_tcp = false;
        if let Some(pool) = live_pool.as_ref() {
            // Ask every owner at once. The first fabric in endpoint order
            // sizes the archive budget.
            let fabrics = endpoint_map(&mut clients, |_, client| {
                if !client.live_nvme_configured() {
                    return Ok(None);
                }
                client
                    .open_live_exports(epoch)
                    .map_err(pending_read::transport_error)?;
                Ok(client.live_fabric())
            })?;
            if let Some((transport, address, service)) = fabrics.into_iter().flatten().next() {
                nvme_tcp = transport == crate::distributed::nvmeof::NvmeofTransport::Tcp;
                archive_budget = pool
                    .resource_budget(transport, (&address, service))
                    .map_err(|error| LocalDbError::with_kind(error.kind(), error.to_string()))?;
            }
            // The owner removes previous-epoch archive subsystems and the
            // previous generation's current subsystem at open even if a
            // coordinator controller is still attached. Retire every host
            // controller intent of this database and partition whose NQN is
            // not in the new open's expected set (this epoch's current
            // generation plus its archive shards), before any new controller
            // connects, so the old controllers stop counting against the
            // budget and are never reused. A same-NQN orphan stays adoptable.
            let (expected, scope_prefixes) = expected_controller_nqns(
                config.storage.database,
                &config.endpoints,
                &reports,
                epoch,
            );
            pool.retire_intents_where(|nqn| {
                scope_prefixes.iter().any(|prefix| nqn.starts_with(prefix))
                    && !expected.contains(nqn)
            })
            .map_err(|error| LocalDbError::with_kind(error.kind(), error.to_string()))?;
        }
        let archive_plans = crate::distributed::tcp::live_archive::plan_archive_open(
            &reports,
            &config.live_nvme,
            archive_budget,
            crate::parallelism::available(),
        )
        .map_err(|error| {
            LocalDbError::with_kind(std::io::ErrorKind::OutOfMemory, error.to_string())
        })?;
        recovery_stats.archive_geometry = archive_plans.first().map(|plan| plan.geometry);
        if let Some(plan) = archive_plans.first() {
            eprintln!(
                "live archive geometry: io_queues={} queue_size={}",
                plan.geometry.io_queues, plan.geometry.queue_size,
            );
        }
        let controller_end = archive_plans.first().map_or(u64::MAX, |plan| {
            plan.writer_subsystems
                .saturating_mul(crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM)
                .saturating_mul(config.storage.wal_file_bytes)
        });
        // A grant caches one subsystem: each archive shard, and each current
        // shard this generation can grow to. `read_grants_per_owner` is a
        // wish; a database that needs more gets it, within the allowance.
        // One more than the cap fills: the unretired files need not start at
        // a subsystem boundary.
        let current_shards = crate::distributed::nvmeof::MAX_UNRETIRED_FILES_PER_OWNER
            .div_ceil(crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM)
            + 1;
        let needed = archive_plans
            .iter()
            .zip(&reports)
            .map(|(plan, report)| {
                u64::from(plan.archive_shards)
                    + u64::from(report.current_controllers).max(current_shards)
            })
            .max()
            .unwrap_or(0);
        let config = config.with_read_grants(usize::try_from(needed).unwrap_or(usize::MAX))?;
        if let Some(pool) = &live_pool {
            let clients = config.endpoints.len() * RemoteDatabaseConfig::READ_CONNECTIONS_PER_OWNER;
            pool.raise_capacity(
                clients.saturating_mul(config.read_grants_per_owner.saturating_add(1)),
            );
            let archived = reports
                .iter()
                .map(|report| report.archive_owner_files)
                .sum();
            pending_read::warn_low_fd_limit(archived, reports.len());
        }
        // Recovery is permitted only AFTER every registered node was fenced.
        // Unavailable RF1 nodes stop recovery; max observed sequence is not a
        // substitute for complete inventory or evidence of absent records.
        recovery_stats.fencing_ns = elapsed(fencing_started);
        // The hybrid durable front is fed from the persisted durable-cut record.
        let partitions: Vec<u32> = config
            .endpoints
            .iter()
            .map(|endpoint| endpoint.partition)
            .collect();
        // Every open is a new fencing generation whose owner streams start
        // empty, so the cut fronts start at `{epoch, 0}`: above every batch of an
        // earlier generation, below every batch of this one (A17).
        let cuts = CutSources::new(epoch);
        let mut retained_streams = Vec::new();
        for (node, partition) in partitions.iter().enumerate() {
            for &generation in &histories[node] {
                retained_streams.push((*partition, generation));
            }
        }
        // The cut record is checked before the table opens, so an old format
        // reports its named refusal before a region-version mismatch.
        let loaded_record = durable_cut::CutRecord::load(&path, config.storage.database, epoch)?;
        // Open the archive snapshot and the hybrid table concurrently. Replay
        // reads sealed generations through the archive controllers, so both
        // must complete before replay starts. The archive open is independent
        // of the table open; the join below completes before replay.
        let mut archive_targets: Vec<(
            &mut Client,
            crate::distributed::tcp::live_archive::ArchiveOpenPlan,
        )> = clients
            .iter_mut()
            .zip(&archive_plans)
            .map(|(client, plan)| (client, *plan))
            .collect();
        let (table, archive_open_ns, archive_join_ns, table_open_ns) =
            std::thread::scope(|scope| {
                let archive_handle = scope.spawn(|| {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        hooks::in_archive_open(config.storage.database);
                        let archive_started = Instant::now();
                        let result = endpoint_map(&mut archive_targets, |_, (client, plan)| {
                            if !client.live_nvme_configured() {
                                return Ok(());
                            }
                            client.set_archive_plan(*plan);
                            client
                                .open_live_archive(epoch)
                                .map_err(pending_read::transport_error)
                        });
                        (result, elapsed(archive_started))
                    }))
                    .unwrap_or_else(|_| (Err(LocalDbError::new("archive open worker panicked")), 0))
                });
                let table_result = (|| -> Result<(HybridTable, u64), LocalDbError> {
                    hooks::before_table_open()?;
                    let table_started = Instant::now();
                    let table = HybridTable::open_with_region(
                        &path,
                        Arc::new(shape.clone()),
                        &config.index,
                        cuts,
                        metrics,
                        &partitions,
                        &retained_streams,
                        region,
                    )?;
                    table.validate_partitions(&partitions)?;
                    Ok((table, elapsed(table_started)))
                })();
                // Join the archive opens on every path before replay starts. A
                // panic is mapped to a typed error instead of being resumed.
                let join_started = Instant::now();
                let (archive_result, archive_open_ns) =
                    archive_handle.join().unwrap_or_else(|_| {
                        (Err(LocalDbError::new("archive open worker panicked")), 0)
                    });
                let archive_join_ns = elapsed(join_started);
                match (table_result, archive_result) {
                    (Ok((table, table_open_ns)), Ok(_)) => Ok((
                        Arc::new(table),
                        archive_open_ns,
                        archive_join_ns,
                        table_open_ns,
                    )),
                    (Err(table_error), Err(archive_error)) => Err(LocalDbError::new(format!(
                        "table open failed: {table_error}; archive open failed: {archive_error}"
                    ))),
                    (Err(error), _) | (_, Err(error)) => Err(error),
                }
            })?;
        recovery_stats.archive_open_ns = archive_open_ns;
        recovery_stats.archive_join_ns = archive_join_ns;
        recovery_stats.table_open_ns = table_open_ns;
        recovery_stats.checkpoint_loaded = table.region_loaded();
        recovery_stats.checkpoint_load_ns = table.region_load_ns();
        // Recovery stops at the first missing batch in version order; epochs
        // below the loaded region cut are already in the stored index.
        let mut cut_plan = durable_cut::RecoveryPlan::new(
            loaded_record,
            config.storage.database,
            table.opened_cut(),
        );
        // The streams to replay are the retained generations each owner holds,
        // all strictly older than this open's fencing generation (Sealed or
        // Abandoned). The serving generation is new (A17): its owner stream
        // starts empty and is never replayed, and asking the owner for its pages
        // fails ("recovery requires sealed immutable epoch"). A stream with a
        // stored front resumes there; one without (a generation opened and not
        // yet snapshotted) replays from its start. Batches below the loaded
        // region's cut are read again and dropped by the replay merge.
        let mut live_streams = Vec::new();
        // One entry per retained stream, up to the bound: looked up, not
        // scanned.
        let opened_fronts: HashMap<(u32, u64), StreamFront> = table
            .opened_fronts()
            .iter()
            .map(|front| ((front.partition, front.generation), *front))
            .collect();
        let complete_tails: HashSet<(u32, u64, u64)> = owner_tails
            .iter()
            .filter(|tail| tail.complete)
            .map(|tail| (tail.partition, tail.generation, tail.durable_end))
            .collect();
        // The retained streams that still hold a batch to replay.
        let mut pending_fronts = Vec::new();
        let mut pending_streams = Vec::new();
        for (node, partition) in partitions.iter().enumerate() {
            for generation in histories[node].iter().copied() {
                live_streams.push((*partition, generation));
                let front = match opened_fronts.get(&(*partition, generation)) {
                    Some(front) => *front,
                    None => {
                        recovery_stats.old_generation_replayed_from_zero += 1;
                        StreamFront {
                            partition: *partition,
                            generation,
                            replay_from: 0,
                            synced_end: 0,
                        }
                    }
                };
                // A final tail at the stored front: every batch of the stream
                // is in the stored index, so no page is asked for it. A tail
                // below the front means the owner lost bytes the index covers;
                // the page request then refuses the open.
                if !complete_tails.contains(&(*partition, generation, front.replay_from)) {
                    pending_streams.push((*partition, generation));
                    pending_fronts.push(front);
                }
            }
        }
        let live: HashSet<(u32, u64)> = live_streams.iter().copied().collect();
        recovery_stats.stale_region_rows_skipped = u64::try_from(
            opened_fronts
                .keys()
                .filter(|stream| !live.contains(stream))
                .count(),
        )
        .unwrap_or(u64::MAX);
        let replay_started = Instant::now();
        let page_limit = config
            .recovery_page_limit()
            .max(config.storage.group_limits.max_batches as usize);
        let report = {
            let mut transport = ReplayTransport {
                clients: &mut clients,
                partitions: &partitions,
                page_limit,
                authority_epoch: epoch,
                fragment_bytes: config.storage.fragment_bytes,
                recovery_timeout: Duration::from_millis(config.live_nvme.connect_timeout_ms),
            };
            replay_into(
                &table,
                &mut transport,
                |version| cut_plan.keep(version),
                &pending_fronts,
                &pending_streams,
            )?
        };
        // Count the replayed suffix in the index's value-byte counter before
        // any snapshot thread or close checkpoint can run. The stored cells'
        // `flushed_at` and this counter share the publication value-byte unit
        // (`address.len`), so replayed cells look as old as they are instead of
        // appearing fresh until a new run writes `snapshot_unload_threshold`.
        table.cuts().add_bytes(report.tail_value_bytes);
        recovery_stats.tail_batches = report.tail_batches;
        recovery_stats.tail_bytes = report.tail_bytes;
        recovery_stats.retired_leftover_controllers = live_pool
            .as_ref()
            .map_or(0, |pool| pool.retired_leftover_controllers());
        recovery_stats.retired_adoptable_leftovers = live_pool
            .as_ref()
            .map_or(0, |pool| pool.retired_adoptable_leftovers());
        recovery_stats.below_cut_skipped = report.below_cut_skipped;
        hooks.during_replay()?;
        recovery_stats.cut_discarded_batches = cut_plan.discarded;
        let recovery_result = cut_plan.finish(epoch, &served_retained);
        if let Some(confirmed) = durable_cut::confirmed_mark(&path)
            && let Some(cut) = recovery_result
                .recovered
                .iter()
                .find(|cut| cut.epoch == confirmed.epoch)
            && cut.recovered_end <= confirmed.sequence
        {
            recovery_stats.cut_below_confirmed = confirmed.sequence - cut.recovered_end + 1;
            eprintln!(
                "DURABLE CUT BELOW CONFIRMED WRITES: epoch={} recovered_end={} confirmed_through={}",
                confirmed.epoch, cut.recovered_end, confirmed.sequence
            );
        }
        for recovered in &recovery_result.recovered {
            eprintln!(
                "DURABLE CUT RECOVERED: epoch={} recovered_end={} last_persisted_cut={} missing={} reason={}",
                recovered.epoch,
                recovered.recovered_end,
                recovered
                    .last_persisted_cut
                    .map_or_else(|| "none".to_owned(), |cut| cut.to_string()),
                recovered.recovered_below_last,
                recovered.reason.as_str()
            );
        }
        recovery_stats.recovered_below_persisted_total = recovery_result
            .recovered
            .iter()
            .filter(|recovered| recovered.recovered_below_last)
            .count() as u64;
        recovery_stats.epochs_stopped_by_older_total = recovery_result
            .recovered
            .iter()
            .filter(|recovered| recovered.reason == RecoveryReason::OlderEpoch)
            .count() as u64;
        recovery_stats.recovered_epochs = recovery_result.recovered;
        let stored_head = table.opened_stored_head();
        let recovered_state_cut = recovery_result.recovered_state_cut;
        if stored_head > recovered_state_cut {
            return Err(LocalDbError::new(format!(
                "stored index may reflect writes above the recovered end: stored_head=({}, {}), recovered_state_cut=({}, {}). The database must be loaded again.",
                stored_head.epoch,
                stored_head.sequence,
                recovered_state_cut.epoch,
                recovered_state_cut.sequence
            )));
        }
        let cut_record_changed = recovery_result.changed;
        let mut cut_record = Some(recovery_result.record);
        recovery_stats.tail_replay_ns = elapsed(replay_started);
        // W1: one thread per database retires a queue a resume detached. It
        // starts before the workers so no resume can find the channel closed.
        let resume_reaper = crate::distributed::tcp::ResumeReaper::start(config.endpoints.len())
            .map_err(LocalDbError::component)?;
        let resume_sender = resume_reaper.sender();
        let resume_writes = config.resume_transient_writes;
        let mut workers = Vec::new();
        // The read lanes take the map these sessions paged: the workers own
        // the sessions from here on.
        let archive_maps: Vec<_> = clients.iter().map(Client::shared_live_archive).collect();
        let concurrent_failure = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let first_failure = Arc::new(std::sync::OnceLock::new());
        let owner_window = concurrent::WriteBounds::new(&config, clients.len()).share;
        let completion = Arc::new(write_core::completion::CoreCompletion::unbound());
        // The per-stream extent queue spans one snapshot interval (A12): the
        // drain runs once per real store, so the queue must hold every extent
        // the interval can allocate. 4 KiB is the smallest owner frame.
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
                concurrent_failure.clone(),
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
        let connection_started = Instant::now();
        let mut prepared_reads = read_setup.finish()?;
        recovery_stats.read_lane_wait_ns = elapsed(connection_started);
        recovery_stats.read_lane_setup_ns = prepared_reads.elapsed_ns;
        recovery_stats.controller_connect_ns = live_metrics
            .as_ref()
            .map_or(0, |metrics| metrics.controller_connect_ns());
        // After the connects of this open: the first one loads `nvme_tcp`.
        if nvme_tcp
            && let Some(warning) =
                bound_nvme_tcp_warning(std::fs::read_to_string(NVME_TCP_WQ_UNBOUND))
        {
            eprintln!("{warning}");
        }
        recovery_stats.created_connections += prepared_reads.clients.len() as u64;
        let lanes_per_owner = RemoteDatabaseConfig::READ_CONNECTIONS_PER_OWNER;
        for (index, client) in prepared_reads.clients.iter_mut().enumerate() {
            let owner = index / lanes_per_owner;
            if let Some(plan) = archive_plans.get(owner) {
                client.set_archive_plan(*plan);
            }
            if let Some(Some(map)) = archive_maps.get(owner) {
                client.share_live_archive(Arc::clone(map));
            }
        }
        let reads = ReadService::from_clients(
            &config,
            epoch,
            prepared_reads.clients,
            &mut recovery_stats,
            first_failure.clone(),
        )?;
        hooks.after_read_setup()?;
        // The truncation decided above and the tracked epoch are durable before
        // any caller can observe this epoch: a discarded batch never returns.
        if cut_record_changed && let Some(record) = &cut_record {
            durable_cut::persist_open_record(&path, record)?;
        }
        durable_cut::clear_confirmed_mark(&path);
        hooks.after_cut_record()?;
        fencing_generations::mark_served(&mut manifest, epoch)?;
        // Before serving, gate DropCells and the hybrid index: a binary of an
        // older format refuses this authority.
        manifest.format = fencing_generations::AUTHORITY_FORMAT;
        persist_manifest(&path, &manifest, CoordinatorIoCategory::Open)?;
        hooks.after_served()?;
        let partition_indexes: HashMap<u32, usize, PositionHashBuilder> = config
            .endpoints
            .iter()
            .enumerate()
            .map(|(i, e)| (e.partition, i))
            .collect();
        let reads = Arc::new(reads);
        let read_cache = Arc::new(ReadCache::new(config.read_cache_bytes));
        let reader = Arc::new(ValueReader::new(
            Arc::clone(&reads),
            Arc::clone(&read_cache),
            Arc::new(shape.clone()),
            table.locations().clone(),
            config.timeout,
        ));
        // The durable-cut actor starts only after offline trim maintenance below:
        // trim may rewrite the open-time record, which the actor then owns.
        let durable_cut_targets: Vec<durable_cut::PollTarget> = config
            .endpoints
            .iter()
            .map(|endpoint| {
                let mut tls = config.tls.clone();
                tls.server_name = endpoint.server_name.clone();
                let address = endpoint.address.clone();
                let client_config = tls_config.clone();
                let timeout = config.timeout;
                // Owners register with the epoch-1 inventory, as in `transports`.
                let expected = config.partition_config(1, endpoint.partition);
                let shape = shape.clone();
                let opened = std::sync::atomic::AtomicBool::new(false);
                durable_cut::PollTarget {
                    partition: endpoint.partition,
                    // The first session opens in `start`, before this epoch
                    // can append; the lane waits on readiness and the poller's
                    // stop wake. That one connect has the whole `timeout`, as
                    // nothing retries it. A durable wait has `timeout`: a
                    // quarter of it for a reconnect leaves time for others
                    // when one gets no answer.
                    connect: Box::new(move |stop| {
                        // Relaxed: the calls are ordered by the thread spawn
                        // between `start` and the poller.
                        let order = std::sync::atomic::Ordering::Relaxed;
                        let within = if opened.swap(true, order) {
                            timeout / 4
                        } else {
                            timeout
                        };
                        Client::connect_progress_shared(
                            &address,
                            &tls,
                            client_config.clone(),
                            timeout,
                            within,
                            expected.clone(),
                            &shape,
                            stop,
                        )
                    }),
                }
            })
            .collect();
        // Older retained streams are seeded from the tail their owner reported in
        // the fence sweep (`owner_tails`), never from what replay read: a lower
        // value would make a generation look covered sooner and stop the
        // relocation scan short. Every owner and retained generation gets an
        // entry (see `stream_positions`), so a missing entry always means "no
        // proof".
        let positions = seed_positions(&partitions, &served_retained, &owner_tails)?;
        let callback_starts = callback_starts::load(
            &manifest.callback_starts,
            config.storage.wal_file_bytes,
            &partitions,
            &histories,
            epoch,
        )?;
        callback_starts::publish_retired_starts(table.locations(), &callback_starts, &manifest);
        // One dedicated renewal session per owner. It is opened like the
        // durable-cut poller's (a plain session over the epoch-1 inventory the
        // owner registered with), and its handshake is interruptible by the
        // renewer's stop wake.
        let lease_duration_ms = config.coordinator_lease_ms;
        let lease_epoch = epoch;
        let lease_holder = rand::random::<[u8; 16]>();
        let lease_targets = coordinator_lease::targets(&config, &tls_config, &shape);
        eprintln!(
            "RECOVERY REPLAY: tail_entries={} replay_buffer_budget={} spills={} \
             spill_total_ns={} spill_max_ns={}",
            report.tail_entries,
            report.replay_buffer_budget,
            report.spills,
            report.spill_total_ns,
            report.spill_max_ns,
        );
        eprintln!(
            "RECOVERY TIMINGS: archive_open_ns={} table_open_ns={} archive_join_ns={} \
             controller_connect_ns={} replay_ns={} checkpoint_load_ns={} fencing_ns={} \
             connection_setup_ns={} tls_config_ns={} read_lane_setup_ns={} read_lane_wait_ns={}",
            recovery_stats.archive_open_ns,
            recovery_stats.table_open_ns,
            recovery_stats.archive_join_ns,
            recovery_stats.controller_connect_ns,
            recovery_stats.tail_replay_ns,
            recovery_stats.checkpoint_load_ns,
            recovery_stats.fencing_ns,
            recovery_stats.connection_setup_ns,
            recovery_stats.tls_config_ns,
            recovery_stats.read_lane_setup_ns,
            recovery_stats.read_lane_wait_ns,
        );
        let core = write_core::core::WriteCore::new(write_core::core::OpenState {
            clients: workers,
            reads,
            read_cache,
            controller_end,
            live_pool,
            live_metrics,
            config,
            shape,
            path,
            epoch,
            table,
            partition_indexes,
            publisher: write_core::core::PublisherState {
                positions,
                callback_starts,
                published_next: 0,
                upper: None,
                latest: None,
                live_latest: None,
                manifest,
                retained_epochs: histories
                    .into_iter()
                    .map(|mut epochs| {
                        epochs.push(epoch);
                        epochs
                    })
                    .collect(),
                checkpoint_tail_batches: recovery_stats.tail_batches as usize,
                checkpoint_tail_bytes: recovery_stats.tail_bytes as usize,
            },
            concurrent_failure,
            first_failure,
            recovery: recovery_stats,
        })?;
        completion.bind(&core);
        // The first grant of every owner must succeed before this database
        // accepts a write. Each write worker's client checks its owner's
        // validity stamp before it submits a frame, so no lease work runs on
        // the submission path.
        let lease = coordinator_lease::CoordinatorLease::start(
            lease_targets,
            lease_epoch,
            lease_holder,
            lease_duration_ms,
            core.clone(),
            #[cfg(test)]
            hooks.lease_hook.take(),
        )?;
        for (index, worker) in core.clients.iter().enumerate() {
            worker
                .client
                .lock()
                .set_lease_validity(lease.validity(index));
        }
        let database = Self {
            core,
            keyspaces,
            reader,
            lease,
            resume_reaper,
            stats_sessions: Mutex::new(None),
            _lock: lock,
        };
        // Offline fencing-generation maintenance (L1): no handle escaped, no
        // write was admitted and the durable-cut actor has not started.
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
        // Record what this open resolved and what every owner serves, after
        // the authority and index are open but before any caller can observe
        // the database. The file is evidence only and is replaced atomically.
        let settings_shape = database
            .core
            .shape
            .to_yaml()
            .map_err(LocalDbError::component)?;
        write_effective_settings(
            &database.core.path,
            &database.core.config,
            &settings_shape,
            &owner_statuses,
        )?;
        database.core.table.start_flat_promotion()?;
        fencing_generations::trim_unused(&database.core, &unused_generations);
        if let Some(guard) = &mut live_open_guard {
            guard.disarm();
        }
        Ok(database)
    }
}
