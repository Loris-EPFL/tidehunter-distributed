//! The owner side of a database session: admission of request frames under
//! byte and slot credits, dispatch to the control owner and reply delivery.

use super::*;
use std::ops::ControlFlow;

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

/// A decoded request: its envelope, its frame length and the owner deadline
/// stamped at receipt.
type DecodedRequest = (Envelope<Request>, usize, Instant);

/// The request window of one database session under its credits. The session
/// thread drives it: deadlines, output, completions, admission, dispatch, then
/// a wait.
struct SessionLoop<'a> {
    node: &'a Arc<StorageNode>,
    session_id: u64,
    limits: TcpLimits,
    shutdown: &'a ServeShutdown,
    client_verifier: Option<&'a dyn rustls::server::danger::ClientCertVerifier>,
    stream: Session,
    progress: wait::OwnerProgress<'a>,
    completed: mpsc::SyncSender<WorkCompletion>,
    completions: mpsc::Receiver<WorkCompletion>,
    /// Every admitted request whose reply has not left.
    pending: HashMap<u64, ServerPending>,
    replay_stages: replay_page::ReplayStages,
    /// Admitted requests that wait for dispatch, in arrival order.
    controls: VecDeque<(u64, Request)>,
    /// Live extent adoptions wait in their own bounded lane, so an adoption
    /// never takes a dispatch slot ahead of a control request that has already
    /// arrived (see `merge_adoption_lane`).
    adoptions: VecDeque<(u64, Request)>,
    /// One decoded request may await credits; no input is read behind it. Its
    /// deadline still applies.
    held_request: Option<DecodedRequest>,
    /// Stream requests on the control workers.
    active_appends: usize,
    /// An exclusive control is on the control workers.
    barrier_active: bool,
    /// Dispatched requests whose completion has not arrived.
    workers: usize,
    retained_bytes: usize,
    initialized: bool,
    last_id: u64,
    idle_since: Instant,
}

impl SessionLoop<'_> {
    /// Sweep until the peer, the database or the server ends the session.
    fn run(&mut self) -> Result<(), TcpError> {
        while !self.shutdown.is_stopped() && !self.node.is_closed() {
            self.progress.begin_sweep()?;
            self.check_deadlines(Instant::now())?;
            let mut progressed = self.stream.progress()?;
            retire_responses(
                &mut self.stream,
                &mut self.pending,
                &mut self.retained_bytes,
                &mut self.replay_stages,
            );
            progressed |= self.harvest_completions()?;
            match self.admit_requests()? {
                ControlFlow::Continue(received) => progressed |= received,
                ControlFlow::Break(()) => return Ok(()),
            }
            progressed |= self.dispatch()?;
            progressed |= self.flush_replies()?;
            if progressed {
                self.idle_since = Instant::now();
            }
            self.wait(progressed)?;
        }
        Ok(())
    }

    /// `io_timeout` bounds the initial `Status`, partial frames and accepted
    /// work; a healthy established connection may remain idle indefinitely.
    fn check_deadlines(&self, now: Instant) -> Result<(), TcpError> {
        let control = &self.node.control_context;
        let timeout = self.limits.io_timeout;
        if let Some((&id, request)) = self.pending.iter().find(|(_, read)| now >= read.deadline) {
            let stage = if request.response_queued {
                "was still sending its response"
            } else if request.ready_response.is_some() {
                "had a response ready to send"
            } else {
                "was still executing"
            };
            return Err(request.deadline_error(
                Some(control),
                id,
                stage,
                now,
                format!(
                    "{}{}",
                    self.replay_stages.describe(id, request, now),
                    self.node.owner_queue_note()
                ),
            ));
        }
        if let Some((envelope, _, _)) = self
            .held_request
            .as_ref()
            .filter(|(_, _, deadline)| now >= *deadline)
        {
            let kind = request_kind_code(&envelope.body);
            control.record_deadline_close(kind);
            return Err(TcpError::new(format!(
                "owner request deadline expired: request {} (kind {kind}) was still waiting \
                 for session byte credits; the session is closed",
                envelope.id
            )));
        }
        if self.stream.partial_expired(now, timeout) {
            control.record_deadline_close(0);
            return Err(TcpError::new(format!(
                "owner I/O deadline expired: a request frame stayed incomplete for {timeout:?}; \
                 the session is closed"
            )));
        }
        if !self.initialized
            && self.pending.is_empty()
            && now.duration_since(self.idle_since) >= timeout
        {
            control.record_deadline_close(0);
            return Err(TcpError::new(format!(
                "owner I/O deadline expired: no Status request within {timeout:?} of connect; \
                 the session is closed"
            )));
        }
        Ok(())
    }

    /// Turn the control workers' completions into ready replies.
    fn harvest_completions(&mut self) -> Result<bool, TcpError> {
        let mut progressed = false;
        while let Ok(completion) = self.completions.try_recv() {
            progressed = true;
            self.workers -= 1;
            self.progress.completed(completion.id);
            if self
                .pending
                .get(&completion.id)
                .is_some_and(|request| request.is_append)
            {
                self.active_appends = self.active_appends.checked_sub(1).ok_or_else(|| {
                    TcpError::new("stream completion without active session admission")
                })?;
            } else {
                self.barrier_active = false;
            }
            let response = completion
                .response
                .unwrap_or_else(|error| Response::Error(error.into()));
            queue_response(&mut self.pending, completion.id, response)?;
        }
        Ok(progressed)
    }

    /// Admit requests while the window and the credits allow. Continues with
    /// whether a new frame arrived; breaks when the peer closed and nothing is
    /// outstanding.
    fn admit_requests(&mut self) -> Result<ControlFlow<(), bool>, TcpError> {
        let mut received = false;
        for _ in 0..SESSION_REQUESTS {
            // Peer receipt can precede local TX completion. Backpressure,
            // rather than reject, the next valid window while credits live.
            if self.pending.len() == SESSION_REQUESTS {
                break;
            }
            let request = match self.held_request.take() {
                Some(held) => held,
                None => match self.receive_request()? {
                    ControlFlow::Continue(Some(request)) => {
                        received = true;
                        request
                    }
                    ControlFlow::Continue(None) => break,
                    ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
                },
            };
            if let Some(held) = self.admit(request)? {
                self.held_request = Some(held);
                break;
            }
        }
        Ok(ControlFlow::Continue(received))
    }

    /// The next request, or `None` while no frame is complete. Breaks when the
    /// peer closed at a frame boundary with nothing outstanding.
    fn receive_request(&mut self) -> Result<ControlFlow<(), Option<DecodedRequest>>, TcpError> {
        let received = match self.stream.receive(self.limits.max_frame_bytes) {
            Ok(received) => received,
            // A peer that closed at a frame boundary neither sends nor reads
            // again. End the session; report only cut-off work.
            Err(_) if self.stream.peer_finished() && self.pending.is_empty() => {
                return Ok(ControlFlow::Break(()));
            }
            Err(_) if self.stream.peer_finished() => {
                let note = self.replay_stages.closed_session_note(&self.pending);
                return Err(TcpError::new(format!(
                    "peer closed the session with {} accepted requests outstanding{note}{}",
                    self.pending.len(),
                    self.node.owner_queue_note()
                )));
            }
            Err(error) => return Err(error),
        };
        let Some((frame, frame_len)) = received else {
            return Ok(ControlFlow::Continue(None));
        };
        self.idle_since = Instant::now();
        let envelope: Envelope<Request> = self
            .stream
            .decode(&frame[..frame_len], self.limits.max_frame_bytes)?;
        self.stream.recycle_input(frame);
        let deadline = Instant::now() + envelope.body.timeout(self.limits.io_timeout);
        Ok(ControlFlow::Continue(Some((envelope, frame_len, deadline))))
    }

    /// Check one decoded request, take its credits and queue or answer it.
    /// Returns it unchanged if it must wait for credits.
    fn admit(&mut self, request: DecodedRequest) -> Result<Option<DecodedRequest>, TcpError> {
        let (envelope, frame_bytes, deadline) = request;
        self.check_session_rules(&envelope)?;
        let charge = request_charge(&envelope.body, frame_bytes, self.limits.max_frame_bytes);
        if charge > SESSION_BYTES {
            return Err(TcpError::new("request exceeds session byte credits"));
        }
        let adoption = matches!(&envelope.body, Request::AdoptLiveExtent { .. });
        // A full adoption lane holds the request like missing byte credits
        // do: it is never dropped, and its deadline bounds the wait.
        if charge > SESSION_BYTES.saturating_sub(self.retained_bytes)
            || adoption && self.adoptions.len() == ADOPTION_LANE_DEPTH
        {
            return Ok(Some((envelope, frame_bytes, deadline)));
        }
        self.last_id = envelope.id;
        self.initialized = true;
        self.retained_bytes += charge;
        self.pending.insert(
            envelope.id,
            ServerPending {
                deadline,
                kind: request_kind_code(&envelope.body),
                timeout: envelope.body.timeout(self.limits.io_timeout),
                charge,
                response_queued: false,
                ready_response: None,
                is_append: control::is_stream_request(&envelope.body),
            },
        );
        if matches!(&envelope.body, Request::ReplayLiveWal { .. }) {
            self.replay_stages.accept(envelope.id);
        }
        // A holder check must not wait behind an exclusive control, and a
        // session probe must not wait for the control queue or its owner-wide
        // flush barrier.
        let control = &self.node.control_context;
        if reply::answer_holder_check(&mut self.pending, &envelope, control)?
            || reply::answer_session_probe(&mut self.pending, &envelope, control, self.limits)?
        {
            return Ok(None);
        }
        let lane = if adoption {
            &mut self.adoptions
        } else {
            &mut self.controls
        };
        lane.push_back((envelope.id, envelope.body));
        Ok(None)
    }

    /// The protocol, ID order, handshake and credential rules of a request.
    fn check_session_rules(&self, envelope: &Envelope<Request>) -> Result<(), TcpError> {
        if envelope.protocol != PROTOCOL || envelope.id <= self.last_id {
            return Err(TcpError::new(
                "invalid, duplicate or nonmonotonic request ID",
            ));
        }
        if !self.initialized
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
        if self.initialized && matches!(&envelope.body, Request::Status { .. }) {
            // Reusing a live TLS channel must not let an expired client
            // credential create a new authority. Initial status already
            // follows a fresh mTLS handshake; ordinary I/O stays unchanged.
            // A probe-first session is initialized, so its later Status
            // takes this same check.
            self.node.note_peer_revalidation();
            revalidate_client_peer(
                self.stream.conn.as_ref(),
                self.client_verifier,
                rustls::pki_types::UnixTime::now(),
            )?;
        }
        Ok(())
    }

    /// Offer each queued request to the control owner once, in the sweep that
    /// decoded it. A busy control owner cannot block unrelated requests.
    fn dispatch(&mut self) -> Result<bool, TcpError> {
        merge_adoption_lane(&mut self.controls, &mut self.adoptions);
        let mut progressed = false;
        let mut blocked = false;
        // Each pass pops one entry and pushes back at most one.
        for _ in 0..self.controls.len() {
            let Some((id, request)) = self.controls.pop_front() else {
                break;
            };
            let is_append = control::is_stream_request(&request);
            // A sealed-epoch page reads immutable bytes: no stream wait.
            let waits_for_appends =
                !is_append && !control::is_sealed_replay_page(&request) && self.active_appends != 0;
            if blocked || self.barrier_active || waits_for_appends {
                self.controls.push_back((id, request));
                blocked = true;
                continue;
            }
            let long_poll = LongPoll::follows(&request);
            let work = control::ControlWork {
                id,
                session: self.session_id,
                request,
                limits: self.limits,
                queued: None,
                charge: self.pending[&id].charge,
                completed: self.completed.clone(),
                progress: Some(self.progress.notify()?),
            };
            match self.node.control.try_submit(work) {
                control::Submit::Accepted => {
                    if long_poll {
                        self.progress.submitted(id);
                    }
                    if is_append {
                        self.active_appends += 1;
                    } else {
                        self.barrier_active = true;
                    }
                    self.workers += 1;
                    self.replay_stages.dispatch(id);
                }
                control::Submit::Full(work) => {
                    // Do not let a later fence or seal pass a backpressured
                    // stream request on this authenticated lane.
                    self.controls.push_back((id, work.request));
                    blocked = true;
                    continue;
                }
                control::Submit::Stopped => {
                    // The owner's workers exited after a failed persistence or
                    // a shutdown, so a retry could only wait out this request's
                    // deadline. Answer now and let the caller fail fast.
                    // Nothing ran, so no grant, pin or receipt changes.
                    self.node.control.hooks().owner_failed_answer();
                    queue_response(
                        &mut self.pending,
                        id,
                        Response::Error(super::WireError::owner_failed(
                            "log control owner stopped (failed persistence or shutdown)",
                        )),
                    )?;
                }
            }
            progressed = true;
        }
        Ok(progressed)
    }

    /// Queue the ready replies and give them an output turn at once, not
    /// behind the next sweep's socket read.
    fn flush_replies(&mut self) -> Result<bool, TcpError> {
        let queued = flush_responses(
            &mut self.stream,
            &mut self.pending,
            self.limits,
            &self.replay_stages,
            Some(&self.node.control_context),
        )?;
        if queued {
            self.stream.progress_output()?;
        }
        Ok(queued)
    }

    /// Wait for a worker's reply or the peer; a sweep that cannot wait only
    /// yields.
    fn wait(&mut self, progressed: bool) -> Result<(), TcpError> {
        let quiet =
            self.held_request.is_none() && self.controls.is_empty() && self.adoptions.is_empty();
        if self.progress.park(
            &mut self.stream,
            progressed,
            quiet,
            self.workers,
            &self.pending,
        )? {
            return Ok(());
        }
        let deadline = match self.stream.idle_wait(
            self.limits,
            progressed,
            !self.pending.is_empty() || self.held_request.is_some(),
            self.initialized,
            self.idle_since,
        ) {
            IdleWait::Until(deadline) => Some(deadline),
            IdleWait::Forever => None,
            IdleWait::Skip => {
                poll_pause(progressed);
                self.node.note_paused_sweep();
                return Ok(());
            }
        };
        self.stream
            .wait_idle(deadline, self.shutdown, &self.node.close_wake)?;
        Ok(())
    }

    /// End the session: tell a live peer why, close the transport, wait for the
    /// dispatched work and release the session's pins.
    fn close(mut self, result: &Result<(), TcpError>) {
        // The peer's error then names the owner's deadline or failure instead
        // of a bare connection close. `Ok` with a live peer means the server or
        // the database is shutting down.
        if !self.stream.peer_closed {
            let limit = self.limits.max_frame_bytes;
            match result {
                Err(error) => self.stream.send_close_notice(&error.to_string(), limit),
                Ok(()) => self
                    .stream
                    .send_close_notice("owner node is shutting down", limit),
            }
        }
        self.stream.abort();
        // A disconnected caller cancels delivery, not accepted control work.
        // Without the session's own sender, a request that died with its
        // worker closes the channel instead of being waited for.
        drop(self.completed);
        while self.workers != 0 && self.completions.recv().is_ok() {
            self.workers -= 1;
        }
        // The session can no longer release its own pins: drop them here so a
        // zombie coordinator cannot defer a retirement forever.
        self.node.release_session_pins(self.session_id);
    }
}

/// Serve one database session until it ends.
#[allow(
    clippy::too_many_arguments,
    reason = "the session context is one connection's fixed inputs; a struct only renames them"
)]
pub(in crate::distributed::tcp) fn serve_session(
    node: &Arc<StorageNode>,
    session_id: u64,
    stream: Session,
    limits: TcpLimits,
    shutdown: &ServeShutdown,
    client_verifier: Option<&dyn rustls::server::danger::ClientCertVerifier>,
    first_request: Option<DecodedRequest>,
) -> Result<(), TcpError> {
    let (completed, completions) = mpsc::sync_channel(SESSION_REQUESTS);
    let mut session = SessionLoop {
        node,
        session_id,
        limits,
        shutdown,
        client_verifier,
        stream,
        progress: wait::OwnerProgress::new(node, shutdown),
        completed,
        completions,
        pending: HashMap::new(),
        replay_stages: replay_page::ReplayStages::new(),
        controls: VecDeque::new(),
        adoptions: VecDeque::new(),
        held_request: first_request,
        active_appends: 0,
        barrier_active: false,
        workers: 0,
        retained_bytes: 0,
        initialized: false,
        last_id: 0,
        idle_since: Instant::now(),
    };
    let result = session.run();
    session.close(&result);
    result
}
