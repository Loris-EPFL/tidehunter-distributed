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
/// A nudge (`sync`) adopts leased frames and asks the log syncer to run one barrier
/// that syncs everything appended and installs the strict live root over it. The
/// nudge never syncs on this worker: it parks, and the hub answers it when the
/// barrier publishes, or at the deadline with the current report.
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
        // A lookup only: the guard drops before any adoption or sync below.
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
        // The adoption scan is bounded in-memory work; the barrier is not. The
        // nudge raises a barrier demand on the log's syncer instead of running one
        // here: a slow fsync must not hold this request's control slot, and the
        // hub answers the poll when the barrier publishes or at the deadline.
        log.self_adopt_live_extent()
            .map_err(|error| owner_error(&log, error))?;
        // The nudge's test hooks run at the top of every live nudge, before the
        // lag gate: a nudge that finds the report already current must still
        // reach them, as the inline barrier's hooks did.
        #[cfg(test)]
        log.progress_nudge_hooks()
            .map_err(|error| owner_error(&log, error))?;
        let progress = log.durable_progress();
        // Lag implies an append, which starts the frontier and fixes the tier anyway;
        // an idle log must not start a frontier here.
        let target = if progress.appended_end > progress.synced_end {
            shared
                .frontier_for(&log)?
                .request_barrier_sync()
                .map_err(|error| {
                    // A failed frontier is terminal; a stopped one is a normal
                    // fence/seal/retire and must stay retryable.
                    if error == crate::distributed::durability::frontier::FrontierError::Failed {
                        TcpError::owner_stopped(format!("durable progress sync failed: {error}"))
                    } else {
                        TcpError::component(error)
                    }
                })?
        } else {
            progress.synced_end
        };
        Wake::Synced(target)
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
