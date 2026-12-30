//! The second stage of an open: reserve a fencing generation and fence every
//! owner at it.

use super::*;
use crate::distributed::hybrid::region::HybridControlRegion;
use crate::distributed::nvmeof::live_metrics::{LiveFenceEvidence, LiveNvmeMetrics};
use crate::distributed::tcp::FencePrepareReport;

/// What the owners answered to the fence of a new generation.
pub(super) struct Fenced {
    /// The generation this open serves.
    pub(super) epoch: u64,
    /// The stored control region, read before the fence.
    pub(super) region: Option<HybridControlRegion>,
    /// The served retained generations below `epoch`.
    pub(super) served_retained: Vec<u64>,
    /// Per owner, in endpoint order: the retained generations it holds.
    pub(super) histories: Vec<Vec<u64>>,
    /// Per owner: the generations it holds that no open served.
    pub(super) unused_generations: Vec<Vec<u64>>,
    pub(super) owner_tails: Vec<OwnerTail>,
    /// Per owner: what sizes its archive controllers.
    pub(super) reports: Vec<FencePrepareReport>,
    pub(super) owner_statuses: Vec<NodeStatus>,
}

pub(super) fn reserve_and_fence(
    path: &Path,
    config: &RemoteDatabaseConfig,
    manifest: &mut AuthorityManifest,
    clients: &mut [Client],
    holder: [u8; 16],
    metrics: &LiveNvmeMetrics,
    hooks: &OpenHooks,
) -> Result<Fenced, LocalDbError> {
    // The one place the stream bound is enforced before anything is persisted:
    // a reservation that would take `owners x (retained + 1)` past the
    // control-region bound is refused here, with the manifest untouched and no
    // owner fenced. Trimming first is not possible: an owner trim is fenced by
    // the reserved generation itself. The soft pressure signal after open is
    // what keeps databases from getting here. Only generations that served get
    // a stream (see `seed_positions`), so any number of failed opens leaves the
    // bound alone.
    check_stream_bound(
        config.endpoints.len(),
        fencing_generations::served_below(manifest, manifest.next_generation).len(),
    )?;
    // The refusals that need no fence come before the reservation: each open
    // that reserves uses up one of the generations of the database's life.
    if let Some(lost) = durable_cut::refused_mark(path)
        && config.accept_lost_writes != Some(lost)
    {
        let record = path.join(durable_cut::REFUSED);
        return Err(LocalDbError::refuse_recorded_lost_writes(lost, &record));
    }
    // The stored fronts say where an owner may start scanning an unsealed
    // stream and what that scan must reach; the table open reuses them.
    let region = HybridRegionStore::read(&path.join(CONTROL_REGION_FILE))?;
    if let Some(region) = &region {
        let next = manifest.next_generation;
        let generations = fencing_generations::served_below(manifest, next);
        region.check_location_room(config.endpoints.iter().flat_map(|endpoint| {
            generations
                .iter()
                .chain([&next])
                .map(|&generation| (endpoint.partition, generation))
        }))?;
    }
    // A service that restarts a refused open again and again would use up the
    // generations; each further one waits longer.
    let wait = fencing_generations::reopen_wait(manifest);
    if !wait.is_zero() {
        eprintln!(
            "the last {} opens reserved a fencing generation and did not serve: waiting {wait:?} \
             before the next one",
            fencing_generations::unserved_reservations(manifest)
        );
        hooks.wait_before_reservation(wait);
    }
    // One durable replacement drops a previous reservation, appends Reserved(g)
    // and advances the never-reused counter before ANY owner may activate g.
    // The next successful open trims what a failed one left on owners.
    let epoch = fencing_generations::reserve(manifest, config.storage.database)?;
    persist_manifest(path, manifest, CoordinatorIoCategory::Open)?;
    hooks.after_reservation()?;
    // The authority's served retained generations: the streams this open loads
    // and replays, and one recovery entry per served epoch.
    let served_retained = fencing_generations::served_below(manifest, epoch);
    // Normal opens fence all endpoints concurrently, after the inactive durable
    // reservation.
    let fence_count = hooks.fence_count(clients.len());
    let owners = &*manifest;
    let answers = endpoint_map(&mut clients[..fence_count], |node, client| {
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
        hooks.before_fence(client, epoch, holder);
        let status = match client.fence_or_repeat(epoch, holder, starts) {
            Ok(status) => status,
            Err(error) => {
                let taken = error.kind() == std::io::ErrorKind::AlreadyExists;
                let error = LocalDbError::with_kind(error.kind(), format!("fence: {error}"));
                // A generation another open took is an answer, so that every
                // owner is heard; any other failure ends the open.
                return if taken { Ok(Err(error)) } else { Err(error) };
            }
        };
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
            fencing_generations::owner_history(partition, &entries, owners, epoch)?;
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
        metrics.record_fence(LiveFenceEvidence {
            partition,
            authority_epoch: epoch,
            target: client
                .live_target_stats()
                .map_err(LocalDbError::component)?,
        });
        let report = status.fence_prepare.clone();
        Ok(Ok((history, unused, tails, (report, status))))
    })?;
    if answers.len() == config.endpoints.len() && answers.iter().all(Result::is_err) {
        // Another open holds the generation on every owner: this open changed
        // nothing there. Without its reservation this directory stays behind
        // the owners, so a later open of it is refused before it fences and
        // takes the database from the open that serves.
        fencing_generations::give_back(manifest, epoch);
        persist_manifest(path, manifest, CoordinatorIoCategory::Open)?;
    }
    let fenced = answers.into_iter().collect::<Result<Vec<_>, _>>()?;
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
    let reports = fence_reports
        .into_iter()
        .map(|report| {
            report
                .map(|report| *report)
                .ok_or_else(|| LocalDbError::new("fence reply missing archive prepare report"))
        })
        .collect::<Result<_, _>>()?;
    Ok(Fenced {
        epoch,
        region,
        served_retained,
        histories,
        unused_generations,
        owner_tails,
        reports,
        owner_statuses,
    })
}
