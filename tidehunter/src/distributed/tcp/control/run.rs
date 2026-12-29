//! The loop of one control worker and the stages of one command.

use super::*;

/// `CONTROL_WORKERS` identical workers drain one FIFO. Stream requests run in
/// parallel; controls are exclusive barriers (see `next_work`).
pub(super) fn run(shared: &Shared) {
    while let Some((work, _slot, diag)) = next_work(shared) {
        execute(shared, work, diag);
    }
}

/// Run one dequeued command and complete it, or park it in a hub.
fn execute(shared: &Shared, work: ControlWork, diag: ControlDiag) {
    let ControlWork {
        id,
        session,
        request,
        limits,
        queued: _,
        charge,
        completed,
        progress,
    } = work;
    let ticket = Ticket {
        id,
        charge,
        completed,
        began: Instant::now(),
        diag,
    };
    shared.hooks.before_request(&request);
    if shared.context.terminal.load(Ordering::Acquire)
        && !shared.context.permits_recovery_control(&request)
    {
        let poisoned = TcpError::new("log control authority is poisoned; reopen required");
        return ticket.complete(shared, Err(poisoned));
    }
    match request {
        Request::LeaseLiveExtent { epoch, .. }
        | Request::PreleaseLiveExtent { epoch, .. }
        | Request::AdoptLiveExtent { epoch, .. } => {
            shared.context.hooks.before_live_extent(&request);
            let response = guarded(
                shared,
                "live extent owner panicked; outcome unknown; reopen authority",
                || live_extent(shared, ticket.id, epoch, request),
            );
            ticket.complete(shared, response);
        }
        Request::DurableProgress {
            authority_epoch,
            epoch,
            after,
            max_wait_ms,
            sync,
        } => {
            let poll = guarded(
                shared,
                "durable progress poll panicked; outcome unknown; reopen authority",
                || durable_progress_poll(shared, authority_epoch, epoch, after, max_wait_ms, sync),
            );
            finish_durable_progress(shared, ticket, progress, poll);
        }
        Request::WaitLiveArchiveRetirementStatus {
            epoch,
            include_carryover,
            after_status_revision,
            after_retired,
            limit,
            wait_after_revision,
            max_wait_ms,
        } => {
            let query = StatusWait {
                epoch,
                include_carryover,
                after_status_revision,
                after_retired,
                limit,
                wait_after_revision,
                frame_limit: limits.max_frame_bytes,
            };
            retirement_status_wait(shared, ticket, progress, query, max_wait_ms);
        }
        _ => control(shared, ticket, session, request, limits),
    }
}

/// Run one handler. A panic poisons the owner and leaves the outcome unknown.
fn guarded<T>(
    shared: &Shared,
    panicked: &'static str,
    handler: impl FnOnce() -> Result<T, TcpError>,
) -> Result<T, TcpError> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(handler)).unwrap_or_else(|_| {
        shared.context.poison_readers();
        Err(TcpError::new(panicked))
    })
}

/// A lease, prelease or adoption of `epoch`: a stream request on a log with its
/// frontier attached.
fn live_extent(
    shared: &Shared,
    id: u64,
    epoch: u64,
    request: Request,
) -> Result<Response, TcpError> {
    // A lapsed lease refuses every write of its epoch before any owner file is
    // touched.
    shared.context.coordinator_lease.check_writable(epoch)?;
    let mut probe = GrantProbe::start();
    let log = shared.context.active_log(epoch)?;
    probe.log_found();
    // The frontier freezes the durability policy before any extent can be
    // returned to the coordinator.
    let frontier = shared.frontier_for(&log)?;
    probe.frontier_ready();
    let closes_extent = matches!(&request, Request::AdoptLiveExtent { close: true, .. });
    let reply = shared.context.handle_live_extent(request)?;
    shared.hooks.granted(probe, id, &reply, &log);
    if matches!(&reply, Response::LiveLeased(_)) {
        shared.trigger_file_preparation(&log);
    }
    // Adoption itself requests no per-frame sync. Extent close requests the
    // fragment-boundary sync.
    if closes_extent {
        frontier.request_sync().map_err(TcpError::component)?;
    }
    Ok(reply)
}

/// Answer a durable-progress poll, or park it in the progress hub.
fn finish_durable_progress(
    shared: &Shared,
    ticket: Ticket,
    progress: Option<super::progress_wait::CompletionNotify>,
    poll: Result<DurablePoll, TcpError>,
) {
    match poll {
        Ok(DurablePoll::Park {
            identity,
            log,
            wake,
            deadline,
        }) => {
            // The hub bounds parked polls itself. The control admission ends
            // here, so a parked poll never holds a control slot or delays the
            // quiescence check of a live target shutdown.
            release(shared, ticket.charge);
            shared.progress.park(Box::new(durable_progress::Waiter {
                id: ticket.id,
                completed: ticket.completed,
                identity,
                log,
                wake,
                deadline,
                progress,
            }));
        }
        Ok(DurablePoll::Ready(report)) => {
            ticket.complete(shared, Ok(Response::DurableProgress(report)));
        }
        Err(error) => ticket.complete(shared, Err(error)),
    }
}

/// Answer a retirement status wait whose revision already moved, or park it in
/// its hub.
fn retirement_status_wait(
    shared: &Shared,
    ticket: Ticket,
    progress: Option<super::progress_wait::CompletionNotify>,
    query: StatusWait,
    max_wait_ms: u32,
) {
    let reply = guarded(
        shared,
        "archive retirement status wait panicked; outcome unknown; reopen authority",
        || query.read(&shared.context.inventory.lock()),
    );
    match reply {
        Ok(reply) if query.moved(&reply) => {
            ticket.complete(shared, Ok(Response::LiveArchiveRetirementStatus(reply)));
        }
        Ok(_) => {
            let deadline = Instant::now() + archive_retirement_wait::capped_wait(max_wait_ms);
            release(shared, ticket.charge);
            shared
                .archive_retirement_wait
                .park(Box::new(archive_retirement_wait::Waiter {
                    id: ticket.id,
                    completed: ticket.completed,
                    context: shared.context.clone(),
                    query,
                    deadline,
                    progress,
                }));
        }
        Err(error) => ticket.complete(shared, Err(error)),
    }
}

/// Every other command: the flush barrier if it takes one, the effects on the
/// hubs and the preparer, and the handler.
fn control(shared: &Shared, ticket: Ticket, session: u64, request: Request, limits: TcpLimits) {
    if takes_flush_barrier(&request)
        && let Err(error) = flush_barrier(shared, &request)
    {
        return ticket.complete(shared, Err(error));
    }
    // Parked polls belong to the authority or stream this control may end. The
    // hub drops them (and their log references) before it runs: a live fence
    // requires the old log to have no other strong handle.
    if matches!(&request, Request::Fence { .. } | Request::Seal { .. }) {
        shared.progress.retire_parked();
    }
    let fenced_epoch = match &request {
        Request::Fence { epoch, .. } => Some(*epoch),
        _ => None,
    };
    let retirement_status_changed = matches!(
        &request,
        Request::RetireArchiveFiles { .. }
            | Request::AckArchiveRetirement { .. }
            | Request::DeleteArchiveShard { .. }
            | Request::OpenLiveArchive { .. }
            | Request::Fence { .. }
    );
    let response = guarded(
        shared,
        "log control owner panicked; outcome may be unknown; reopen authority",
        || {
            shared
                .context
                .handle_draining(session, request, limits, |log| shared.retire_syncer(log))
        },
    );
    if let (Some(epoch), Ok(_)) = (fenced_epoch, &response) {
        // The epoch is live and its first lease will come soon: prepare its
        // first file while the coordinator replays and loads its index.
        shared.prepare_fenced_epoch(epoch);
    }
    if retirement_status_changed {
        shared.archive_retirement_wait.changed();
    }
    ticket.complete(shared, response);
}

/// Whether a control waits for the ordered flush queue before it runs.
///
/// These take no owner-wide flush. A cold record grant establishes its own
/// covering data barrier; joining the flusher might self-adopt an unrelated
/// predecessor or wait for durable metadata. Live export creation reads file
/// names and inodes and grants no bytes. File maintenance needs none: a sealed
/// file's bytes are already covered by the WAL root's synced end (the
/// retirement of an older sealed stream still takes it). A pin release removes
/// one inventory entry: a flush would hold the release, and with it the lane's
/// control turn, for as long as the barrier stalls. Status and statistics read
/// counters or snapshots: a wedged syncer must not turn them into a long
/// exclusive blockage of the FIFO.
fn takes_flush_barrier(request: &Request) -> bool {
    match request {
        Request::ResolveLiveRecords { .. }
        | Request::OpenLiveExports { .. }
        | Request::OpenLiveArchive { .. }
        | Request::LiveArchiveMapPage { .. }
        | Request::LiveArchiveRetirementStatus { .. }
        | Request::ReleaseLiveEpochPin { .. }
        | Request::Status { .. }
        | Request::PartitionStats
        | Request::LiveTargetStats => false,
        request => !is_maintenance_request(request) || is_sealed_retirement(request),
    }
}

/// Wait until the flusher passed a barrier of this control. A full queue or a
/// late flusher fails only this control; a stopped flusher stops the owner.
fn flush_barrier(shared: &Shared, request: &Request) -> Result<(), TcpError> {
    let (done, passed) = mpsc::sync_channel(0);
    // Enqueue without blocking under the queue lock: the channel can hold the
    // abandoned barriers of earlier timed-out controls, and a blocking send
    // here would stop every path that needs that lock.
    let enqueued = {
        let queue = shared.queue.lock();
        (!queue.flush_failed).then(|| shared.flush.try_send(FlushCommand::Barrier(done)))
    };
    match enqueued {
        Some(Ok(())) => {}
        Some(Err(mpsc::TrySendError::Full(_))) => {
            // The flusher is slower than the whole queue. Nothing was touched:
            // the worker continues and the flusher keeps serving what it holds.
            return Err(TcpError::with_kind(
                io::ErrorKind::WouldBlock,
                "flush barrier: the owner flush queue is full",
            ));
        }
        Some(Err(mpsc::TrySendError::Disconnected(_))) | None => return Err(stop_owner(shared)),
    }
    shared.hooks.barrier_enqueued();
    let limit = shared.hooks.barrier_timeout();
    let timeout = match request {
        Request::Fence { unsynced_bytes, .. } => {
            limit.saturating_add(super::fence_write_back(*unsynced_bytes))
        }
        _ => limit,
    };
    match passed.recv_timeout(timeout) {
        Ok(()) => Ok(()),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            // The flusher may still be running. Nothing was touched, so only
            // this control fails and the authority stays live.
            shared
                .context
                .flush_barrier_expired
                .fetch_add(1, Ordering::Relaxed);
            Err(TcpError::with_kind(
                io::ErrorKind::TimedOut,
                "flush barrier: the owner flusher did not answer a flush barrier in time",
            ))
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => Err(stop_owner(shared)),
    }
}

/// Persistence stopped: poison the owner and admit no further work.
fn stop_owner(shared: &Shared) -> TcpError {
    shared.context.poison_readers();
    let mut queue = shared.queue.lock();
    queue.flush_failed = true;
    queue.stopped = true;
    TcpError::new("log persistence owner stopped")
}
