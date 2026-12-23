//! Reply queue and reply-lease bookkeeping of an owner session.
//!
//! A control worker's completion becomes a resident reply: it waits in the
//! session's `pending` map, is encoded once the request's own deadline still
//! holds, and refunds its byte lease only when the local submission retires.
//! The replay-page stage note of an expired reply comes from
//! [`super::replay_page`].

use super::*;

#[derive(Serialize, Deserialize)]
pub(in crate::distributed::tcp) struct Envelope<T> {
    pub(in crate::distributed::tcp) protocol: u32,
    pub(in crate::distributed::tcp) id: u64,
    pub(in crate::distributed::tcp) body: T,
}

/// Answer a coordinator lease renewal inline, ahead of the control queue.
///
/// A renewal is memory work of the database's lease cell: it touches no log or
/// export, so an exclusive control (`control_active`) does not order it. Answer
/// it here so a fence, seal or trim can never lapse a live coordinator. Returns
/// true when the request was a renewal and its reply is queued.
pub(super) fn answer_renewal(
    pending: &mut HashMap<u64, ServerPending>,
    envelope: &Envelope<Request>,
    control: &super::super::control::ControlContext,
) -> Result<bool, TcpError> {
    let Request::RenewCoordinatorLease {
        authority_epoch,
        holder,
        duration_ms,
    } = &envelope.body
    else {
        return Ok(false);
    };
    // Relaxed: a test arms this before it starts the request.
    #[cfg(test)]
    if control
        .refuse_next_renewal
        .swap(false, std::sync::atomic::Ordering::Relaxed)
    {
        let error = TcpError::new("injected lease refusal");
        queue_response(pending, envelope.id, Response::Error(error.into()))?;
        return Ok(true);
    }
    let response = match control
        .coordinator_lease
        .renew(*authority_epoch, *holder, *duration_ms)
    {
        Ok(granted_ms) => Response::CoordinatorLease { granted_ms },
        Err(error) => Response::Error(error.into()),
    };
    queue_response(pending, envelope.id, response)?;
    Ok(true)
}

/// Answer a storage-free session probe inline, ahead of the control queue.
///
/// A write resume uses the probe for its session rebuild: it reads the latched
/// inventory snapshot and the session limits, touches no log, grants nothing
/// and takes no flush barrier, so the handshake survives a stalled owner
/// storage path. It performs the same protocol and database binding checks as
/// `Status`. Returns true when the request was a probe and its reply is queued.
pub(super) fn answer_session_probe(
    pending: &mut HashMap<u64, ServerPending>,
    envelope: &Envelope<Request>,
    control: &super::super::control::ControlContext,
    limits: TcpLimits,
) -> Result<bool, TcpError> {
    let Request::SessionProbe { protocol, database } = &envelope.body else {
        return Ok(false);
    };
    let response = match control.session_status(*protocol, *database, limits) {
        Ok(status) => Response::Status(StatusReply::Database(status)),
        Err(error) => Response::Error(error.into()),
    };
    queue_response(pending, envelope.id, response)?;
    Ok(true)
}

/// Removes the front output frame once its completion fence has retired.
/// Check and removal share one borrow, so no unreachable `pop_front` result exists.
pub(super) fn pop_retired(output: &mut VecDeque<Output>, completed: u64) -> Option<Output> {
    if output.front()?.fence? <= completed {
        output.pop_front()
    } else {
        None
    }
}

// Stable diagnostic codes, independent of bincode enum discriminants and
// features; codes of removed requests are never reused. The table is
// documented in owner_events.rs. The macro defines the match, the code list
// and the diagnostic names from one source, so a test can check every slot
// of the owner's deadline-close array against it.
macro_rules! request_kind_codes {
    ($($pattern:pat => ($code:expr, $name:literal)),+ $(,)?) => {
        pub(super) fn request_kind_code(request: &Request) -> u64 {
            match request {
                $($pattern => $code,)+
            }
        }

        /// Stable diagnostic name of a request kind, for the owner's control
        /// request log. The names match the `owner_events.rs` code table.
        pub(in crate::distributed::tcp) fn request_kind_name(request: &Request) -> &'static str {
            match request {
                $($pattern => $name,)+
            }
        }

        #[cfg(test)]
        pub(super) const REQUEST_KIND_CODES: &[u64] = &[$($code),+];
    };
}

request_kind_codes! {
    Request::RetirementFiles { .. } => (2, "retirement_files"),
    Request::Status { .. } => (5, "status"),
    Request::Fence { .. } => (6, "fence"),
    Request::Seal { .. } => (10, "seal"),
    Request::Stats => (11, "stats"),
    Request::StatsDetailed => (13, "stats_detailed"),
    Request::ConnectionProfile { .. } => (14, "connection_profile"),
    Request::OwnerTimelineArm { .. } => (16, "owner_timeline_arm"),
    Request::OwnerTimelineFetch { .. } => (17, "owner_timeline_fetch"),
    // Code 18 stays reserved for the retired CheckpointPosition request.
    Request::RetiredCheckpointPosition { .. } => (18, "checkpoint_position"),
    Request::RetireWalFiles { .. } => (20, "retire_wal_files"),
    Request::ReleaseLiveEpochPin { .. } => (26, "release_live_epoch_pin"),
    Request::ResolveLiveRecords { .. } => (29, "resolve_live_records"),
    Request::LiveTargetStats => (31, "live_target_stats"),
    Request::ShutdownLiveTarget { .. } => (32, "shutdown_live_target"),
    Request::LeaseLiveExtent { .. } => (33, "lease_live_extent"),
    Request::AdoptLiveExtent { .. } => (34, "adopt_live_extent"),
    Request::OpenLiveExports { .. } => (35, "open_live_exports"),
    Request::PreleaseLiveExtent { .. } => (36, "prelease_live_extent"),
    Request::ReplayLiveWal { .. } => (37, "replay_live_wal"),
    Request::ReadEvidence { .. } => (38, "read_evidence"),
    Request::ProcessResources { .. } => (39, "process_resources"),
    Request::DurableProgress { .. } => (44, "durable_progress"),
    Request::PartitionStats => (45, "partition_stats"),
    Request::InventoryPage(_) => (46, "inventory_page"),
    Request::CheckTrimGeneration(_) => (47, "check_trim_generation"),
    Request::TrimGeneration(_) => (48, "trim_generation"),
    Request::FileInventoryPage { .. } => (49, "file_inventory_page"),
    Request::RelocationPage { .. } => (50, "relocation_page"),
    Request::ProvisionDatabase { .. } => (51, "provision_database"),
    Request::DropDatabase { .. } => (52, "drop_database"),
    Request::RenewCoordinatorLease { .. } => (53, "renew_coordinator_lease"),
    Request::SessionProbe { .. } => (54, "session_probe"),
    Request::OpenLiveArchive { .. } => (55, "open_live_archive"),
    Request::LiveArchiveMapPage { .. } => (56, "live_archive_map_page"),
    Request::RetireArchiveFiles { .. } => (57, "retire_archive_files"),
    Request::LiveArchiveRetirementStatus { .. } => (58, "live_archive_retirement_status"),
    Request::AckArchiveRetirement { .. } => (59, "ack_archive_retirement"),
    Request::DeleteArchiveShard { .. } => (60, "delete_archive_shard"),
    Request::WaitLiveArchiveRetirementStatus { .. } => (61, "wait_live_archive_retirement_status"),
}

/// Bytes a request reserves in its session and in the owner queue until its
/// reply left: its frame or the largest reply it can produce, whichever is
/// larger. A reply of one record reserves the recycled output buffer, which it
/// may be written into; every other reply may fill a frame.
pub(super) fn request_charge(
    request: &Request,
    frame_bytes: usize,
    max_frame_bytes: usize,
) -> usize {
    let reply = match request {
        Request::LeaseLiveExtent { .. }
        | Request::PreleaseLiveExtent { .. }
        | Request::AdoptLiveExtent { .. }
        | Request::DurableProgress { .. }
        | Request::RenewCoordinatorLease { .. }
        | Request::SessionProbe { .. }
        | Request::ReleaseLiveEpochPin { .. }
        | Request::Seal { .. } => max_frame_bytes.min(super::SPARE_OUTPUT_BYTES),
        _ => max_frame_bytes,
    };
    frame_bytes.max(reply).saturating_add(512)
}

pub(super) fn queue_response(
    pending: &mut HashMap<u64, ServerPending>,
    id: u64,
    response: Response,
) -> Result<(), TcpError> {
    let request = pending
        .get_mut(&id)
        .ok_or_else(|| TcpError::new("response has no request owner"))?;
    if request.response_queued || request.ready_response.is_some() {
        return Err(TcpError::new("duplicate server completion"));
    }
    request.ready_response = Some(response);
    crate::distributed::owner_events::record(
        crate::distributed::owner_events::OwnerEventKind::ControlReplied,
        request.partition,
        id,
        0,
    );
    Ok(())
}

pub(super) fn flush_responses(
    stream: &mut Session,
    pending: &mut HashMap<u64, ServerPending>,
    limits: TcpLimits,
    mut diagnostics: Option<&mut ConnectionProfile>,
    replay_stages: &super::replay_page::ReplayStages,
    control: Option<&super::super::control::ControlContext>,
) -> Result<bool, TcpError> {
    let mut progressed = false;
    for (&id, request) in pending.iter_mut() {
        // `take` on an empty option still copies the whole response, and this
        // runs for every pending request on every sweep.
        if request.ready_response.is_none() {
            continue;
        }
        // Check the deadline while the reply is still present, so the stage
        // note can name a reply that was ready but not queued.
        let now = Instant::now();
        if now >= request.deadline {
            return Err(request.deadline_error(
                control,
                id,
                "had a response ready to send",
                now,
                replay_stages.describe(id, request, now),
            ));
        }
        let Some(response) = request.ready_response.take() else {
            continue;
        };
        let began = request.measured.then(Instant::now);
        stream.queue_response(id, response, limits.max_frame_bytes)?;
        if request.measured
            && let Some(profile) = diagnostics.as_deref_mut()
        {
            profile.response_encode_ns += began.map_or(0, elapsed_ns);
        }
        request.output_started = request.measured.then(Instant::now);
        request.response_queued = true;
        stream.stats.retained_reply_credit_bytes += request.charge as u64;
        stream.stats.peak_retained_reply_credit_bytes = stream
            .stats
            .peak_retained_reply_credit_bytes
            .max(stream.stats.retained_reply_credit_bytes);
        progressed = true;
    }
    Ok(progressed)
}

pub(super) fn retire_responses(
    stream: &mut Session,
    pending: &mut HashMap<u64, ServerPending>,
    retained_bytes: &mut usize,
    mut diagnostics: Option<&mut ConnectionProfile>,
    replay_stages: &mut super::replay_page::ReplayStages,
) {
    // Completion of plaintext/TLS submission alone never refunds reply leases.
    pending.retain(|id, request| {
        let keep = !request.response_queued || stream.output_pending(*id);
        if !keep {
            // The reply left the owner: the page stage is no longer needed.
            // Until here the entry answers where a page stopped.
            replay_stages.complete(*id);
            *retained_bytes -= request.charge;
            stream.stats.retained_reply_credit_bytes -= request.charge as u64;
            if request.measured
                && let Some(profile) = diagnostics.as_deref_mut()
            {
                profile.response_send_ns += request.output_started.map_or(0, elapsed_ns);
            }
        }
        keep
    });
}
