//! Durable-progress poll: validate one poll and answer it now or park it.

use super::*;

/// The outcome of a validated durable-progress poll.
pub(super) enum DurablePoll {
    Ready(durable_progress::DurableProgressReport),
    Park {
        identity: PollIdentity,
        log: std::sync::Weak<crate::distributed::storage::PartitionLog>,
        wake: Wake,
        deadline: Instant,
    },
}

/// Validate a poll and answer it now when its condition holds or its wait is zero.
/// A nudge (`sync`) asks, under one state lock and with no file I/O, whether the
/// log syncer has work: an open live extent with leased bytes it has not adopted,
/// or a synced frontier lagging the appended one. When it does, the nudge raises
/// a barrier demand and parks; the syncer adopts before it persists, so the
/// serving round makes the leased bytes durable and installs the strict live root
/// over them. The hub answers the parked poll when the round completes, or at the
/// deadline with the current report.
pub(super) fn durable_progress_poll(
    shared: &Shared,
    authority_epoch: u64,
    epoch: u64,
    after: u64,
    max_wait_ms: u32,
    sync: bool,
) -> Result<DurablePoll, TcpError> {
    #[cfg(not(test))]
    let wait = durable_progress::capped_wait(max_wait_ms);
    #[cfg(test)]
    let wait = Duration::from_millis(u64::from(max_wait_ms)).min(Duration::from_millis(
        // Relaxed: see `progress_cap_ms`.
        shared.progress_cap_ms.load(Ordering::Relaxed),
    ));
    let deadline = Instant::now() + wait;
    let (identity, log) = {
        // A lookup only: the guard drops before the demand raise below.
        let inventory = shared.context.inventory.lock();
        let identity = PollIdentity {
            database: shared.context.partition.inventory.database,
            partition: shared.context.partition.partition,
            authority_epoch,
            epoch,
            incarnation: inventory.incarnation(),
        };
        (
            identity,
            inventory.durable_progress_log(authority_epoch, epoch)?,
        )
    };
    let Some(log) = log else {
        return Ok(DurablePoll::Ready(
            identity.report(LogDurableProgress::default()),
        ));
    };
    let wake = if sync {
        // The nudge runs no adoption scan and no sync on this worker: the scan
        // reads the WAL file, and a control worker that ran it inline was held
        // for minutes behind a stalled disk. The syncer adopts before it
        // persists every round, so a raised demand covers the work; the poll
        // parks on the raise epoch and the hub answers it when the serving
        // round completes.
        #[cfg(test)]
        log.progress_nudge_hooks()
            .map_err(|error| owner_error(&log, error))?;
        let (progress, unadopted) = log.nudge_progress();
        let lagging = progress.appended_end > progress.synced_end;
        if lagging || unadopted {
            // Lag implies an append, which starts the frontier and fixes the
            // tier anyway; unadopted leased bytes imply a live grant. An idle
            // log must not start a frontier here.
            let frontier = shared.frontier_for(&log)?;
            let (_target, raise_epoch) = frontier.request_barrier_sync().map_err(|error| {
                // A failed frontier is terminal; a stopped one is a normal
                // fence/seal/retire and must stay retryable.
                if error == crate::distributed::durability::frontier::FrontierError::Failed {
                    TcpError::owner_stopped(format!("durable progress sync failed: {error}"))
                } else {
                    TcpError::component(error)
                }
            })?;
            Wake::Barrier(raise_epoch)
        } else {
            // No work the owner can see: the report is current and the ready
            // check below answers it at once.
            Wake::Synced(progress.synced_end)
        }
    } else {
        Wake::Generation(after)
    };
    let progress = log.durable_progress();
    if wake.ready(&progress) || Instant::now() >= deadline {
        return Ok(DurablePoll::Ready(identity.report(progress)));
    }
    Ok(DurablePoll::Park {
        identity,
        log: Arc::downgrade(&log),
        wake,
        deadline,
    })
}

/// A fatally poisoned owner writer cannot recover in this epoch, and its
/// frontier is failed: tag the poll error so the durable cut fails closed
/// instead of retrying to the waiter's timeout. Every other storage error
/// keeps its ordinary class.
fn owner_error(
    log: &crate::distributed::storage::PartitionLog,
    error: crate::distributed::storage::StorageError,
) -> TcpError {
    // Only a fatal writer poison is terminal. `IncompleteLiveFrame` also
    // surfaces as `Poisoned`, but it is a recoverable state: a retry adopts the
    // suffix. `Unknown` is set together with `Fatal` by `persist_scope_with`.
    let terminal = log.persist_failed()
        && matches!(
            &error,
            crate::distributed::storage::StorageError::Poisoned
                | crate::distributed::storage::StorageError::Unknown(_)
        );
    if terminal {
        TcpError::owner_stopped(error.to_string())
    } else {
        TcpError::component(error)
    }
}
