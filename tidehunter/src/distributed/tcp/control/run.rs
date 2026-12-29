//! The loop of one control worker.

use super::*;

/// Outcome of the non-blocking barrier enqueue under the queue lock.
enum BarrierEnqueue {
    Sent,
    /// The flusher has not drained the channel: reject only this control.
    Full,
    /// The flusher stopped or persistence already failed: keep the poison path.
    Failed,
}

pub(super) fn run(shared: &Shared) {
    // CONTROL_WORKERS identical workers drain one FIFO. Stream requests run in
    // parallel; controls are exclusive barriers (see `next_work`).
    while let Some((work, _slot, diag)) = next_work(shared) {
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
        // Stamped at dequeue: the completion diagnostic reports the handling
        // time of every request.
        let began = Some(Instant::now());
        shared.hooks.before_request(&request);
        if shared.context.terminal.load(Ordering::Acquire)
            && !shared.context.permits_recovery_control(&request)
        {
            complete(
                shared,
                id,
                charge,
                completed,
                Err(TcpError::new(
                    "log control authority is poisoned; reopen required",
                )),
                began,
                diag,
            );
            continue;
        }
        let request = match request {
            request @ (Request::LeaseLiveExtent { .. }
            | Request::PreleaseLiveExtent { .. }
            | Request::AdoptLiveExtent { .. }) => {
                shared.context.hooks.before_live_extent(&request);
                let epoch = match &request {
                    Request::LeaseLiveExtent { epoch, .. }
                    | Request::PreleaseLiveExtent { epoch, .. }
                    | Request::AdoptLiveExtent { epoch, .. } => *epoch,
                    _ => unreachable!("matched live extent request"),
                };
                let response = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    // A lapsed lease refuses every write of its epoch before any
                    // owner file is touched.
                    shared.context.coordinator_lease.check_writable(epoch)?;
                    let mut probe = GrantProbe::start();
                    let log = shared.context.active_log(epoch)?;
                    probe.log_found();
                    let frontier = shared.frontier_for(&log)?;
                    probe.frontier_ready();
                    let adoption = matches!(&request, Request::AdoptLiveExtent { .. });
                    let closes_extent =
                        matches!(&request, Request::AdoptLiveExtent { close: true, .. });
                    // frontier_for freezes this authoritative policy before
                    // any extent can be returned to the coordinator.
                    let reply = shared.context.handle_live_extent(request)?;
                    shared.hooks.granted(probe, id, &reply, &log);
                    if matches!(&reply, Response::LiveLeased(_)) {
                        shared.trigger_file_preparation(&log);
                    }
                    // Adoption itself requests no per-frame sync. Extent close
                    // requests the fragment-boundary sync.
                    if adoption && closes_extent {
                        frontier.request_sync().map_err(TcpError::component)?;
                    }
                    Ok(reply)
                }))
                .unwrap_or_else(|_| {
                    shared.context.poison_readers();
                    Err(TcpError::new(
                        "live extent owner panicked; outcome unknown; reopen authority",
                    ))
                });
                complete(shared, id, charge, completed, response, began, diag);
                continue;
            }
            Request::DurableProgress {
                authority_epoch,
                epoch,
                after,
                max_wait_ms,
                sync,
            } => {
                let poll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    durable_progress_poll(shared, authority_epoch, epoch, after, max_wait_ms, sync)
                }))
                .unwrap_or_else(|_| {
                    shared.context.poison_readers();
                    Err(TcpError::new(
                        "durable progress poll panicked; outcome unknown; reopen authority",
                    ))
                });
                match poll {
                    Ok(DurablePoll::Park {
                        identity,
                        log,
                        wake,
                        deadline,
                    }) => {
                        // The hub bounds parked polls itself. The control admission
                        // ends here, so a parked poll never holds a control slot or
                        // delays the quiescence check of a live target shutdown.
                        release(shared, charge);
                        shared.progress.park(Box::new(durable_progress::Waiter {
                            id,
                            completed,
                            identity,
                            log,
                            wake,
                            deadline,
                            progress,
                        }));
                    }
                    Ok(DurablePoll::Ready(report)) => complete(
                        shared,
                        id,
                        charge,
                        completed,
                        Ok(Response::DurableProgress(report)),
                        began,
                        diag,
                    ),
                    Err(error) => complete(shared, id, charge, completed, Err(error), began, diag),
                }
                continue;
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
                let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let inventory = shared.context.inventory.lock();
                    inventory.live_archive_retirement_status(
                        epoch,
                        include_carryover,
                        after_status_revision,
                        after_retired,
                        limit,
                        limits.max_frame_bytes,
                    )
                }))
                .unwrap_or_else(|_| {
                    shared.context.poison_readers();
                    Err(TcpError::new(
                        "archive retirement status wait panicked; outcome unknown; reopen authority",
                    ))
                });
                match reply {
                    Ok(reply) if reply.status_revision > wait_after_revision => complete(
                        shared,
                        id,
                        charge,
                        completed,
                        Ok(Response::LiveArchiveRetirementStatus(reply)),
                        began,
                        diag,
                    ),
                    Ok(_) => {
                        let deadline =
                            Instant::now() + archive_retirement_wait::capped_wait(max_wait_ms);
                        release(shared, charge);
                        shared.archive_retirement_wait.park(Box::new(
                            archive_retirement_wait::Waiter {
                                id,
                                completed,
                                context: shared.context.clone(),
                                epoch,
                                include_carryover,
                                after_status_revision,
                                after_retired,
                                limit,
                                wait_after_revision,
                                frame_limit: limits.max_frame_bytes,
                                deadline,
                                progress,
                            },
                        ));
                    }
                    Err(error) => complete(shared, id, charge, completed, Err(error), began, diag),
                }
                continue;
            }
            request => request,
        };

        // Cold record grants establish their own covering data barrier. A grant
        // must not join the flusher: that barrier may
        // self-adopt an unrelated predecessor or wait for durable metadata.
        // Lifecycle controls other than pin release still drain the ordered flush queue.
        // File maintenance needs no flush: a sealed file's bytes are already
        // covered by the WAL root's synced end. The retirement of an older
        // sealed stream still takes it, on its own worker: only its scheduling
        // differs from the other exclusive controls.
        // Live export creation reads file names and inodes and grants no
        // bytes: an owner-wide flush would only delay a read. So despite its
        // name, `read_owned_barrier` means "takes no owner-wide flush".
        // A pin release removes one inventory entry and touches no WAL byte:
        // an owner-wide flush would only couple read-side bookkeeping to the
        // flusher, and a parked persist would hold the release (and, with it,
        // the lane's control turn) for as long as the flush barrier stalls.
        // Status reports the in-memory inventory and session snapshot; health
        // is a snapshot either way. An owner-wide flush would only couple the
        // status reply to the flusher's health: a wedged syncer turned every
        // status into a 20 s exclusive-control FIFO blockage. Diagnostics
        // (Status, PartitionStats, LiveTargetStats) read
        // counters or snapshots and must not join the barrier either.
        let read_owned_barrier = match &request {
            Request::ResolveLiveRecords { .. }
            | Request::OpenLiveExports { .. }
            | Request::OpenLiveArchive { .. }
            | Request::LiveArchiveMapPage { .. }
            | Request::LiveArchiveRetirementStatus { .. }
            | Request::ReleaseLiveEpochPin { .. }
            | Request::Status { .. }
            | Request::PartitionStats
            | Request::LiveTargetStats => true,
            request => is_maintenance_request(request) && !is_sealed_retirement(request),
        };
        let (barrier_ok, barrier_expired) = if read_owned_barrier {
            (true, false)
        } else {
            let (barrier_done, barrier_result) = mpsc::sync_channel(0);
            // Enqueue without blocking under the queue lock: the channel can
            // hold the abandoned barriers of earlier timed-out controls, and a
            // blocking send here would stop every path that needs that lock.
            let enqueued = {
                let queue = shared.queue.lock();
                if queue.flush_failed {
                    BarrierEnqueue::Failed
                } else {
                    match shared.flush.try_send(FlushCommand::Barrier(barrier_done)) {
                        Ok(()) => BarrierEnqueue::Sent,
                        Err(mpsc::TrySendError::Full(_)) => BarrierEnqueue::Full,
                        Err(mpsc::TrySendError::Disconnected(_)) => BarrierEnqueue::Failed,
                    }
                }
            };
            if matches!(enqueued, BarrierEnqueue::Full) {
                // The flusher is slower than the whole queue. Nothing was
                // touched, so only this control fails; the worker continues and
                // the flusher keeps serving what it already holds.
                complete(
                    shared,
                    id,
                    charge,
                    completed,
                    Err(TcpError::with_kind(
                        std::io::ErrorKind::WouldBlock,
                        "flush barrier: the owner flush queue is full",
                    )),
                    began,
                    diag,
                );
                continue;
            }
            if matches!(enqueued, BarrierEnqueue::Sent) {
                shared.hooks.barrier_enqueued();
                let limit = shared.hooks.barrier_timeout();
                let timeout = match &request {
                    Request::Fence { unsynced_bytes, .. } => {
                        limit.saturating_add(super::fence_write_back(*unsynced_bytes))
                    }
                    _ => limit,
                };
                let result = barrier_result.recv_timeout(timeout);
                let expired = result == Err(mpsc::RecvTimeoutError::Timeout);
                (result.is_ok(), expired)
            } else {
                (false, false)
            }
        };
        if barrier_expired {
            // The flusher did not answer this barrier in time; it may still be
            // running. Nothing was touched, so only this control fails with its
            // named stage and the authority stays live.
            shared
                .context
                .flush_barrier_expired
                .fetch_add(1, Ordering::Relaxed);
            complete(
                shared,
                id,
                charge,
                completed,
                Err(TcpError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    "flush barrier: the owner flusher did not answer a flush barrier in time",
                )),
                began,
                diag,
            );
            continue;
        }
        if !barrier_ok {
            shared.context.poison_readers();
            {
                let mut queue = shared.queue.lock();
                queue.flush_failed = true;
                queue.stopped = true;
            }
            complete(
                shared,
                id,
                charge,
                completed,
                Err(TcpError::new("log persistence owner stopped")),
                began,
                diag,
            );
            continue;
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
        let response = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            shared
                .context
                .handle_draining(session, request, limits, |log| shared.retire_syncer(log))
        }))
        .unwrap_or_else(|_| {
            shared.context.poison_readers();
            Err(TcpError::new(
                "log control owner panicked; outcome may be unknown; reopen authority",
            ))
        });
        if let (Some(epoch), Ok(_)) = (fenced_epoch, &response) {
            // The epoch is live and its first lease will come soon: prepare its
            // first file while the coordinator replays and loads its index.
            shared.prepare_fenced_epoch(epoch);
        }
        if retirement_status_changed {
            shared.archive_retirement_wait.changed();
        }
        complete(shared, id, charge, completed, response, began, diag);
    }
}
