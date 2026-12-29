//! The fourth stage of an open: load the stored index and replay the retained
//! generations above it, up to the durable cut.

use super::*;
use crate::distributed::nvmeof::live_pool::LiveControllerPool;
use crate::distributed::tcp::live_archive::ArchiveOpenPlan;

/// The recovered index, and the durable-cut record the open must persist before
/// the new epoch serves.
pub(super) struct Recovered {
    pub(super) table: Arc<HybridTable>,
    pub(super) cut_record: Option<durable_cut::CutRecord>,
    pub(super) cut_record_changed: bool,
    pub(super) partitions: Vec<u32>,
}

#[allow(
    clippy::too_many_arguments,
    reason = "what one recovery reads: the fence's answer, the sessions and the archive plans"
)]
pub(super) fn recover(
    path: &Path,
    shape: &KeyShape,
    config: &RemoteDatabaseConfig,
    metrics: Arc<Metrics>,
    pool: &LiveControllerPool,
    fenced: &mut Fenced,
    clients: &mut [Client],
    archive_plans: &[ArchiveOpenPlan],
    stats: &mut RecoveryStats,
    hooks: &OpenHooks,
) -> Result<Recovered, LocalDbError> {
    let epoch = fenced.epoch;
    let partitions: Vec<u32> = config
        .endpoints
        .iter()
        .map(|endpoint| endpoint.partition)
        .collect();
    // The hybrid durable front is fed from the persisted durable-cut record.
    // Every open is a new fencing generation whose owner streams start empty, so
    // the cut fronts start at `{epoch, 0}`: above every batch of an earlier
    // generation, below every batch of this one.
    let cuts = CutSources::new(epoch);
    let mut retained_streams = Vec::new();
    for (node, partition) in partitions.iter().enumerate() {
        for &generation in &fenced.histories[node] {
            retained_streams.push((*partition, generation));
        }
    }
    // The cut record is checked before the table opens, so an old format
    // reports its named refusal before a region-version mismatch.
    let loaded_record = durable_cut::CutRecord::load(path, config.storage.database, epoch)?;
    let region = fenced.region.take();
    // Open the archive snapshot and the hybrid table concurrently. Replay reads
    // sealed generations through the archive controllers, so both must complete
    // before replay starts. The archive open is independent of the table open;
    // the join below completes before replay.
    let mut archive_targets: Vec<(&mut Client, ArchiveOpenPlan)> = clients
        .iter_mut()
        .zip(archive_plans)
        .map(|(client, plan)| (client, *plan))
        .collect();
    let (table, archive_open_ns, archive_join_ns, table_open_ns) = std::thread::scope(|scope| {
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
                path,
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
        // Join the archive opens on every path before replay starts. A panic is
        // mapped to a typed error instead of being resumed.
        let join_started = Instant::now();
        let (archive_result, archive_open_ns) = archive_handle
            .join()
            .unwrap_or_else(|_| (Err(LocalDbError::new("archive open worker panicked")), 0));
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
    stats.archive_open_ns = archive_open_ns;
    stats.archive_join_ns = archive_join_ns;
    stats.table_open_ns = table_open_ns;
    stats.checkpoint_loaded = table.region_loaded();
    stats.checkpoint_load_ns = table.region_load_ns();
    // Recovery stops at the first missing batch in version order; epochs below
    // the loaded region cut are already in the stored index.
    let mut cut_plan =
        durable_cut::RecoveryPlan::new(loaded_record, config.storage.database, table.opened_cut())
            .starting(hooks.first_sequence());
    let (pending_fronts, pending_streams) = pending_replay(&table, &partitions, fenced, stats);
    let replay_started = Instant::now();
    let page_limit = config
        .recovery_page_limit()
        .max(config.storage.group_limits.max_batches as usize);
    let report = {
        let mut transport = ReplayTransport {
            clients,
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
    // Count the replayed suffix in the index's value-byte counter before any
    // snapshot thread or close checkpoint can run. The stored cells'
    // `flushed_at` and this counter share the publication value-byte unit
    // (`address.len`), so replayed cells look as old as they are instead of
    // appearing fresh until a new run writes `snapshot_unload_threshold`.
    table.cuts().add_bytes(report.tail_value_bytes);
    stats.tail_batches = report.tail_batches;
    stats.tail_bytes = report.tail_bytes;
    stats.tail_entries = report.tail_entries;
    stats.replay_buffer_budget = report.replay_buffer_budget;
    stats.replay_spills = report.spills;
    stats.spill_total_ns = report.spill_total_ns;
    stats.spill_max_ns = report.spill_max_ns;
    stats.retired_leftover_controllers = pool.retired_leftover_controllers();
    stats.retired_adoptable_leftovers = pool.retired_adoptable_leftovers();
    stats.below_cut_skipped = report.below_cut_skipped;
    hooks.during_replay()?;
    stats.cut_discarded_batches = cut_plan.discarded;
    let recovery = cut_plan.finish(epoch, &fenced.served_retained);
    // Before anything of this recovery is stored, so that a refused open leaves
    // the next one the same choice.
    report_cut(path, &recovery, config.accept_lost_writes, stats)?;
    let stored_head = table.opened_stored_head();
    let recovered_state_cut = recovery.recovered_state_cut;
    if stored_head > recovered_state_cut {
        return Err(LocalDbError::new(format!(
            "stored index may reflect writes above the recovered end: stored_head=({}, {}), recovered_state_cut=({}, {}). The database must be loaded again.",
            stored_head.epoch,
            stored_head.sequence,
            recovered_state_cut.epoch,
            recovered_state_cut.sequence
        )));
    }
    stats.recovered_epochs = recovery.recovered;
    stats.tail_replay_ns = elapsed(replay_started);
    Ok(Recovered {
        table,
        cut_record: Some(recovery.record),
        cut_record_changed: recovery.changed,
        partitions,
    })
}

/// The retained streams that still hold a batch to replay, and where each
/// resumes.
///
/// The streams are the retained generations each owner holds, all strictly
/// older than this open's fencing generation (Sealed or Abandoned). The serving
/// generation is new: its owner stream starts empty and is never replayed, and
/// asking the owner for its pages fails ("recovery requires sealed immutable
/// epoch"). A stream with a stored front resumes there; one without (a
/// generation opened and not yet snapshotted) replays from its start. Batches
/// below the loaded region's cut are read again and dropped by the replay merge.
fn pending_replay(
    table: &HybridTable,
    partitions: &[u32],
    fenced: &Fenced,
    stats: &mut RecoveryStats,
) -> (Vec<StreamFront>, Vec<(u32, u64)>) {
    let mut live_streams = Vec::new();
    // One entry per retained stream, up to the bound: looked up, not scanned.
    let opened_fronts: HashMap<(u32, u64), StreamFront> = table
        .opened_fronts()
        .iter()
        .map(|front| ((front.partition, front.generation), *front))
        .collect();
    let complete_tails: HashSet<(u32, u64, u64)> = fenced
        .owner_tails
        .iter()
        .filter(|tail| tail.complete)
        .map(|tail| (tail.partition, tail.generation, tail.durable_end))
        .collect();
    let mut pending_fronts = Vec::new();
    let mut pending_streams = Vec::new();
    for (node, partition) in partitions.iter().enumerate() {
        for generation in fenced.histories[node].iter().copied() {
            live_streams.push((*partition, generation));
            let front = match opened_fronts.get(&(*partition, generation)) {
                Some(front) => *front,
                None => {
                    stats.old_generation_replayed_from_zero += 1;
                    StreamFront {
                        partition: *partition,
                        generation,
                        replay_from: 0,
                        synced_end: 0,
                    }
                }
            };
            // A final tail at the stored front: every batch of the stream is in
            // the stored index, so no page is asked for it. A tail below the
            // front means the owner lost bytes the index covers; the page
            // request then refuses the open.
            if !complete_tails.contains(&(*partition, generation, front.replay_from)) {
                pending_streams.push((*partition, generation));
                pending_fronts.push(front);
            }
        }
    }
    let live: HashSet<(u32, u64)> = live_streams.iter().copied().collect();
    stats.stale_region_rows_skipped = u64::try_from(
        opened_fronts
            .keys()
            .filter(|stream| !live.contains(stream))
            .count(),
    )
    .unwrap_or(u64::MAX);
    (pending_fronts, pending_streams)
}

/// Counts what the durable cut decided. A cut below a write that was confirmed
/// before the last fail-stop refuses the open unless `accepted` names exactly
/// that loss: the application did not crash, so it must not lose a write
/// unnoticed. A cut below the persisted one is only reported.
fn report_cut(
    path: &Path,
    recovery: &durable_cut::RecoveryResult,
    accepted: Option<LostWrites>,
    stats: &mut RecoveryStats,
) -> Result<(), LocalDbError> {
    if let Some(confirmed) = durable_cut::confirmed_mark(path)
        && let Some(cut) = recovery
            .recovered
            .iter()
            .find(|cut| cut.epoch == confirmed.epoch)
        && cut.recovered_end <= confirmed.sequence
    {
        let lost = LostWrites {
            epoch: confirmed.epoch,
            first: cut.recovered_end,
            last: confirmed.sequence,
        };
        if accepted != Some(lost) {
            // The next open of this configuration refuses before it fences.
            if let Err(error) = durable_cut::mark_refused(path, lost) {
                eprintln!("cannot record the refused open: {error}");
            }
            return Err(LocalDbError::refuse_lost_writes(lost));
        }
        stats.cut_below_confirmed = confirmed.sequence - cut.recovered_end + 1;
        eprintln!(
            "DURABLE CUT BELOW CONFIRMED WRITES, ACCEPTED: epoch={} recovered_end={} \
             confirmed_through={}",
            confirmed.epoch, cut.recovered_end, confirmed.sequence
        );
    }
    for recovered in recovery
        .recovered
        .iter()
        .filter(|recovered| recovered.recovered_below_last)
    {
        stats.recovered_below_persisted_total += 1;
        eprintln!(
            "DURABLE CUT RECOVERED: epoch={} recovered_end={} last_persisted_cut={} reason={}",
            recovered.epoch,
            recovered.recovered_end,
            recovered
                .last_persisted_cut
                .map_or_else(|| "none".to_owned(), |cut| cut.to_string()),
            recovered.reason.as_str()
        );
    }
    stats.epochs_stopped_by_older_total = recovery
        .recovered
        .iter()
        .filter(|recovered| recovered.reason == RecoveryReason::OlderEpoch)
        .count() as u64;
    Ok(())
}
