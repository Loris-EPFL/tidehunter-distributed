//! The owner side of a database session: admission of request frames under
//! byte and slot credits, dispatch to the control owner and reply delivery.

use super::*;

/// Adoptions this owner session holds in its own lane, waiting behind a control
/// request. One writer session issues one adoption at a time (its reply owns
/// the control slot) and can retry one refused round, so four is a bound, not a
/// guess. The lane only grows while controls are queued; with none queued it
/// drains into the dispatch loop every sweep. The session's own
/// `SESSION_REQUESTS` and `SESSION_BYTES` credits stay the outer bound, and a
/// full lane holds the next decoded frame instead of dropping it. Full-queue
/// policy: wait (stop reading input this sweep).
const ADOPTION_LANE_DEPTH: usize = 4;

pub(super) struct ServerPending {
    pub(super) deadline: Instant,
    /// Request kind code and owner timeout, kept only to name an expired deadline.
    pub(super) kind: u64,
    pub(super) timeout: Duration,
    pub(super) charge: usize,
    pub(super) response_queued: bool,
    pub(super) ready_response: Option<Response>,
    pub(super) is_append: bool,
}

impl ServerPending {
    /// Names the owner deadline that ends the session: which request, at which
    /// stage, after how long. The owner logs it and sends it to the peer before
    /// closing, so the peer does not see only a TLS teardown. `detail` is the
    /// replay-page stage note, empty for every other kind. The close is counted
    /// by request kind, so a stalled storage path names the control that fired.
    pub(super) fn deadline_error(
        &self,
        control: Option<&super::control::ControlContext>,
        id: u64,
        stage: &str,
        now: Instant,
        detail: String,
    ) -> TcpError {
        if let Some(control) = control {
            control.record_deadline_close(self.kind);
        }
        let age = self
            .deadline
            .checked_sub(self.timeout)
            .map_or(self.timeout, |accepted| {
                now.saturating_duration_since(accepted)
            });
        TcpError::new(format!(
            "owner request deadline expired: request {id} (kind {}) {stage} after {age:?} \
             (owner deadline {:?}){detail}; its outcome is unknown and the session is closed",
            self.kind, self.timeout
        ))
    }
}

pub(in crate::distributed::tcp) struct WorkCompletion {
    pub(in crate::distributed::tcp) id: u64,
    pub(in crate::distributed::tcp) response: Result<Response, TcpError>,
}

pub(super) fn revalidate_client_peer(
    server: Option<&rustls::Connection>,
    verifier: Option<&dyn rustls::server::danger::ClientCertVerifier>,
    now: rustls::pki_types::UnixTime,
) -> Result<(), TcpError> {
    let (Some(server), Some(verifier)) = (server, verifier) else {
        if server.is_none() && verifier.is_none() {
            return Ok(());
        }
        return Err(TcpError::new("incomplete TLS peer-revalidation state"));
    };
    let certificates = server
        .peer_certificates()
        .ok_or_else(|| TcpError::new("missing authenticated client certificate"))?;
    let (leaf, chain) = certificates
        .split_first()
        .ok_or_else(|| TcpError::new("empty authenticated client certificate chain"))?;
    verifier
        .verify_client_cert(leaf, chain, now)
        .map_err(TcpError::component)?;
    Ok(())
}

/// Hand the adoption lane to the dispatch loop.
///
/// `close_leased_extent_for_control` settles the leased route with the
/// synchronous `adopt_leased_sync` flush before it sends a seal or fence
/// operation. The owner cannot rely on that order for requests that arrive
/// from different sessions, so this lane keeps an adoption request from holding
/// a dispatch slot ahead of a control request that has already arrived.
///
/// Adoption publishes receipts only for validated bytes below `appended_end`;
/// it never syncs. Controls present in this sweep dispatch first: with no
/// control waiting, every queued adoption is offered; while a control waits,
/// exactly one adoption is offered after the controls, so a continuous control
/// stream cannot starve it. A full lane already stopped the read loop, so this
/// never drops a decoded request.
pub(super) fn merge_adoption_lane(
    controls: &mut VecDeque<(u64, Request)>,
    adoptions: &mut VecDeque<(u64, Request)>,
) {
    if controls.is_empty() {
        controls.append(adoptions);
    } else if let Some(adoption) = adoptions.pop_front() {
        controls.push_back(adoption);
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the session context is one connection's fixed inputs; a struct only renames them"
)]
pub(in crate::distributed::tcp) fn serve_session(
    node: &Arc<StorageNode>,
    session_id: u64,
    mut stream: Session,
    limits: TcpLimits,
    shutdown: &super::ServeShutdown,
    client_verifier: Option<&dyn rustls::server::danger::ClientCertVerifier>,
    first_request: Option<(Envelope<Request>, usize, Instant)>,
) -> Result<(), TcpError> {
    let (completed, completions) = mpsc::sync_channel::<WorkCompletion>(SESSION_REQUESTS);
    let mut pending = HashMap::<u64, ServerPending>::new();
    let mut replay_stages = replay_page::ReplayStages::new();
    let mut controls = VecDeque::<(u64, Request)>::new();
    // Live extent adoptions wait in their own bounded lane, so an adoption
    // request never takes a dispatch slot ahead of a control request that has
    // already arrived (see `merge_adoption_lane`).
    let mut adoptions = VecDeque::<(u64, Request)>::new();
    // One decoded input frame may await byte credits; never drain more input
    // behind it. Its original deadline and the negotiated frame bound apply.
    let mut held_request = first_request;
    let mut active_appends = 0usize;
    let mut barrier_active = false;
    let mut workers = 0usize;
    let mut retained_bytes = 0usize;
    let mut initialized = false;
    let mut last_id = 0;
    let mut idle_since = Instant::now();
    let mut progress = wait::OwnerProgress::new(node, shutdown);
    let result = (|| {
        while !shutdown.is_stopped() && !node.is_closed() {
            progress.begin_sweep()?;
            let now = Instant::now();
            // io_timeout bounds initial Status, partial frames and accepted work;
            // a healthy established connection may remain idle indefinitely.
            if let Some((&id, request)) = pending.iter().find(|(_, read)| now >= read.deadline) {
                let stage = if request.response_queued {
                    "was still sending its response"
                } else if request.ready_response.is_some() {
                    "had a response ready to send"
                } else {
                    "was still executing"
                };
                return Err(request.deadline_error(
                    Some(&node.control_context),
                    id,
                    stage,
                    now,
                    format!(
                        "{}{}",
                        replay_stages.describe(id, request, now),
                        node.owner_queue_note()
                    ),
                ));
            }
            if let Some((envelope, _, _)) = held_request
                .as_ref()
                .filter(|(_, _, deadline)| now >= *deadline)
            {
                node.control_context
                    .record_deadline_close(request_kind_code(&envelope.body));
                return Err(TcpError::new(format!(
                    "owner request deadline expired: request {} (kind {}) was still waiting \
                     for session byte credits; the session is closed",
                    envelope.id,
                    request_kind_code(&envelope.body)
                )));
            }
            if stream.partial_expired(now, limits.io_timeout) {
                node.control_context.record_deadline_close(0);
                return Err(TcpError::new(format!(
                    "owner I/O deadline expired: a request frame stayed incomplete for {:?}; \
                     the session is closed",
                    limits.io_timeout
                )));
            }
            if !initialized
                && pending.is_empty()
                && now.duration_since(idle_since) >= limits.io_timeout
            {
                node.control_context.record_deadline_close(0);
                return Err(TcpError::new(format!(
                    "owner I/O deadline expired: no Status request within {:?} of connect; \
                     the session is closed",
                    limits.io_timeout
                )));
            }
            let mut progressed = stream.progress()?;
            retire_responses(
                &mut stream,
                &mut pending,
                &mut retained_bytes,
                &mut replay_stages,
            );
            while let Ok(completion) = completions.try_recv() {
                progressed = true;
                workers -= 1;
                progress.completed(completion.id);
                if pending
                    .get(&completion.id)
                    .is_some_and(|request| request.is_append)
                {
                    active_appends = active_appends.checked_sub(1).ok_or_else(|| {
                        TcpError::new("stream completion without active session admission")
                    })?;
                } else {
                    barrier_active = false;
                }
                let response = completion
                    .response
                    .unwrap_or_else(|error| Response::Error(error.into()));
                queue_response(&mut pending, completion.id, response)?;
            }
            for _ in 0..SESSION_REQUESTS {
                // Peer receipt can precede local TX completion. Backpressure,
                // rather than reject, the next valid window while credits live.
                if pending.len() == SESSION_REQUESTS {
                    break;
                }
                let (envelope, frame_bytes, deadline) = if let Some(request) = held_request.take() {
                    request
                } else {
                    let received = match stream.receive(limits.max_frame_bytes) {
                        Ok(received) => received,
                        // A peer that closed at a frame boundary neither sends nor
                        // reads again. End the session; report only cut-off work.
                        Err(_) if stream.peer_finished() && pending.is_empty() => {
                            return Ok(());
                        }
                        Err(_) if stream.peer_finished() => {
                            let note = replay_stages.closed_session_note(&pending);
                            return Err(TcpError::new(format!(
                                "peer closed the session with {} accepted requests outstanding\
                                 {note}{}",
                                pending.len(),
                                node.owner_queue_note()
                            )));
                        }
                        Err(error) => return Err(error),
                    };
                    let Some((frame, frame_len)) = received else {
                        break;
                    };
                    progressed = true;
                    idle_since = Instant::now();
                    let envelope: Envelope<Request> =
                        stream.decode(&frame[..frame_len], limits.max_frame_bytes)?;
                    let frame_bytes = frame_len;
                    stream.recycle_input(frame);
                    let timeout = envelope.body.timeout(limits.io_timeout);
                    (envelope, frame_bytes, Instant::now() + timeout)
                };
                if envelope.protocol != PROTOCOL || envelope.id <= last_id {
                    return Err(TcpError::new(
                        "invalid, duplicate or nonmonotonic request ID",
                    ));
                }
                if !initialized
                    && !matches!(
                        &envelope.body,
                        Request::Status {
                            protocol: PROTOCOL,
                            ..
                        } | Request::SessionProbe {
                            protocol: PROTOCOL,
                            ..
                        }
                    )
                {
                    return Err(TcpError::new("status/protocol handshake required"));
                }
                if initialized && matches!(&envelope.body, Request::Status { .. }) {
                    // Reusing a live TLS channel must not let an expired client
                    // credential create a new authority. Initial status already
                    // follows a fresh mTLS handshake; ordinary I/O stays unchanged.
                    // A probe-first session is initialized, so its later Status
                    // takes this same check.
                    node.note_peer_revalidation();
                    revalidate_client_peer(
                        stream.conn.as_ref(),
                        client_verifier,
                        rustls::pki_types::UnixTime::now(),
                    )?;
                }
                let charge = request_charge(&envelope.body, frame_bytes, limits.max_frame_bytes);
                if charge > SESSION_BYTES {
                    return Err(TcpError::new("request exceeds session byte credits"));
                }
                if charge > SESSION_BYTES.saturating_sub(retained_bytes) {
                    held_request = Some((envelope, frame_bytes, deadline));
                    break;
                }
                if matches!(&envelope.body, Request::AdoptLiveExtent { .. })
                    && adoptions.len() == ADOPTION_LANE_DEPTH
                {
                    // The adoption lane is full: hold this decoded request and
                    // stop reading input this sweep. It is never dropped, and
                    // the deadline above still bounds the wait.
                    held_request = Some((envelope, frame_bytes, deadline));
                    break;
                }
                last_id = envelope.id;
                initialized = true;
                retained_bytes += charge;
                pending.insert(
                    envelope.id,
                    ServerPending {
                        deadline,
                        kind: request_kind_code(&envelope.body),
                        timeout: envelope.body.timeout(limits.io_timeout),
                        charge,
                        response_queued: false,
                        ready_response: None,
                        is_append: control::is_stream_request(&envelope.body),
                    },
                );
                if matches!(&envelope.body, Request::ReplayLiveWal { .. }) {
                    replay_stages.accept(envelope.id);
                }
                // A lease renewal must not wait behind an exclusive control,
                // and a session probe must not wait for the control queue or
                // its owner-wide flush barrier.
                if reply::answer_renewal(&mut pending, &envelope, &node.control_context)? {
                    continue;
                }
                if reply::answer_session_probe(
                    &mut pending,
                    &envelope,
                    &node.control_context,
                    limits,
                )? {
                    continue;
                }
                if matches!(&envelope.body, Request::AdoptLiveExtent { .. }) {
                    adoptions.push_back((envelope.id, envelope.body));
                } else {
                    controls.push_back((envelope.id, envelope.body));
                }
            }
            // Dispatch newly decoded requests in this sweep, not after another
            // socket poll. Each queued request gets one bounded attempt; a
            // busy control owner cannot block unrelated requests.
            merge_adoption_lane(&mut controls, &mut adoptions);
            let mut blocked_control = false;
            for _ in 0..controls.len() {
                let Some((id, request)) = controls.pop_front() else {
                    // Unreachable: each pass pops one entry and pushes at most one
                    // back, so `controls.len()` at loop entry bounds the pops.
                    break;
                };
                let is_append = control::is_stream_request(&request);
                // A sealed-epoch page reads immutable bytes: no stream wait.
                let waits_for_appends =
                    !is_append && !control::is_sealed_replay_page(&request) && active_appends != 0;
                if blocked_control || barrier_active || waits_for_appends {
                    controls.push_back((id, request));
                    blocked_control = true;
                    continue;
                }
                let long_poll = LongPoll::follows(&request);
                let notify = progress.notify()?;
                let work = control::ControlWork {
                    id,
                    session: session_id,
                    request,
                    limits,
                    queued: None,
                    charge: pending[&id].charge,
                    completed: completed.clone(),
                    progress: Some(notify),
                };
                match node.control.try_submit(work) {
                    control::Submit::Accepted => {
                        if long_poll {
                            progress.submitted(id);
                        }
                        if is_append {
                            active_appends += 1;
                        } else {
                            barrier_active = true;
                        }
                        workers += 1;
                        replay_stages.dispatch(id);
                    }
                    control::Submit::Full(work) => {
                        // Do not let a later fence/seal pass a backpressured
                        // stream request on this authenticated lane.
                        controls.push_back((id, work.request));
                        blocked_control = true;
                        continue;
                    }
                    control::Submit::Stopped => {
                        // The owner's workers exited after a failed
                        // persistence or a shutdown, so a retry could only
                        // wait out this request's deadline. Answer now and
                        // let the caller fail fast. Nothing ran, so no
                        // grant, pin or receipt changes.
                        node.control.hooks().owner_failed_answer();
                        queue_response(
                            &mut pending,
                            id,
                            Response::Error(super::WireError::owner_failed(
                                "log control owner stopped (failed persistence or shutdown)",
                            )),
                        )?;
                    }
                }
                progressed = true;
            }
            if flush_responses(
                &mut stream,
                &mut pending,
                limits,
                &replay_stages,
                Some(&node.control_context),
            )? {
                // Do not defer a bounded resident reply behind the next sweep's
                // socket read. This is output-only; cold I/O stays off-owner.
                stream.progress_output()?;
                progressed = true;
            }
            if progressed {
                idle_since = Instant::now();
            }
            let quiet = held_request.is_none() && controls.is_empty() && adoptions.is_empty();
            // Wait for a worker's reply or the peer; a sweep that cannot wait
            // only yields.
            if !progress.park(&mut stream, progressed, quiet, workers, &pending)? {
                match stream.idle_wait(
                    limits,
                    progressed,
                    !pending.is_empty() || held_request.is_some(),
                    initialized,
                    idle_since,
                ) {
                    IdleWait::Until(deadline) => {
                        stream.wait_idle(Some(deadline), shutdown, &node.close_wake)?;
                    }
                    IdleWait::Forever => {
                        stream.wait_idle(None, shutdown, &node.close_wake)?;
                    }
                    IdleWait::Skip => {
                        poll_pause(progressed);
                        node.note_paused_sweep();
                    }
                }
            }
        }
        Ok(())
    })();
    // Tell a live peer why its session ends, so its error names the owner's
    // deadline or failure instead of a bare connection close. `Ok` with a live
    // peer means the node's shutdown flag ended the session.
    if !stream.peer_closed {
        match &result {
            Err(error) => stream.send_close_notice(&error.to_string(), limits.max_frame_bytes),
            Ok(()) => {
                stream.send_close_notice("owner node is shutting down", limits.max_frame_bytes)
            }
        }
    }
    stream.abort();
    // A disconnected caller cancels delivery, not accepted control work. Join
    // the bounded worker completions before releasing this session's credits.
    // Without the session's own sender, a request that died with its worker
    // closes the channel instead of being waited for.
    drop(completed);
    while workers != 0 && completions.recv().is_ok() {
        workers -= 1;
    }
    // The session can no longer release its own pins: drop them here so a
    // zombie coordinator cannot defer a retirement forever.
    node.release_session_pins(session_id);
    result
}
