//! The client side of a session: one correlated control exchange at a time.

use super::*;

#[derive(Default)]
pub(in crate::distributed::tcp) struct ClientState {
    /// Per-call cap of one control exchange's budget, applied on top of
    /// [`Request::timeout`]. `None` keeps the request's own policy; a session
    /// replacement and its tests set it to bound the exchange by a deadline.
    pub(in crate::distributed::tcp) control_cap: Option<Duration>,
    pub(super) next_id: u64,
    pub(super) control: Option<(u64, Instant)>,
    pub(super) control_result: Option<Response>,
    /// Stable request-kind name of the slot occupant, so a spent deadline
    /// error names the request that spent it. Set with the slot and cleared
    /// when the slot retires or the connection fails.
    pub(super) control_request: Option<&'static str>,
    pub(super) progressed: bool,
}
impl ClientState {
    pub(super) fn allocate_id(&mut self) -> Result<u64, TcpError> {
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| TcpError::new("request ID space exhausted"))?;
        Ok(self.next_id)
    }
}

impl Client {
    pub(super) fn ensure_connection(&self) -> Result<(), TcpError> {
        let message = "connection requires replacement; request outcome may be unknown";
        if self.broken {
            Err(TcpError::with_kind(io::ErrorKind::NotConnected, message))
        } else {
            Ok(())
        }
    }
    pub(super) fn fail_connection(&mut self) {
        self.broken = true;
        self.stream.abort();
        self.reactor.control = None;
        self.reactor.control_result = None;
        self.reactor.control_request = None;
    }
    pub(crate) fn has_pending_io(&self) -> bool {
        !self.stream.output.is_empty() || self.reactor.control.is_some()
    }
    /// Progress the session's control exchanges (the leased writer's adoption
    /// and lease replies). A failure fails the connection.
    pub(crate) fn progress_session(&mut self) -> Result<(), TcpError> {
        if let Err(error) = self.progress_correlated() {
            self.fail_connection();
            // A write worker's client resumes the leased write path instead of
            // failing the database for a transport break. Every other
            // client keeps the fail-stop contract.
            if self.break_kind(&error).is_some() {
                // The control session is what failed, so the queue is kept and
                // its outstanding CQEs are harvested as usual.
                self.record_original_break(
                    super::live_client::BreakKind::Session,
                    "progress_session",
                    &error,
                );
                self.resume_after_break(super::live_client::BreakKind::Session)?;
                return Ok(());
            }
            return Err(error);
        }
        Ok(())
    }
    pub(in crate::distributed::tcp) fn pause_session_poll(&mut self) -> Result<(), TcpError> {
        if let Some((id, _)) = self.reactor.control
            && self.park_reply(id)?
        {
            return Ok(());
        }
        poll_pause(self.reactor.progressed);
        Ok(())
    }
    pub(super) fn progress_correlated(&mut self) -> Result<(), TcpError> {
        self.progress_correlated_at(Instant::now())
    }

    pub(in crate::distributed::tcp) fn progress_correlated_at(
        &mut self,
        now: Instant,
    ) -> Result<(), TcpError> {
        self.ensure_connection()?;
        if self
            .reactor
            .control
            .is_some_and(|(_, deadline)| now >= deadline)
        {
            return Err(wait::correlated_deadline(self.reactor.control_request));
        }
        self.reactor.progressed = self.stream.progress()?;
        // One exchange is in flight, so read at most its reply. The owner may
        // close right after that reply, and reading on would report the close
        // and discard the reply.
        if let Some((frame, frame_len)) = self.stream.receive(self.frame_limit)? {
            self.reactor.progressed = true;
            let envelope: Envelope<Response> =
                self.stream.decode(&frame[..frame_len], self.frame_limit)?;
            self.stream.recycle_input(frame);
            if envelope.protocol != PROTOCOL {
                return Err(TcpError::new("invalid response protocol"));
            }
            if envelope.id == 0 {
                // ID 0 is never a request: an owner that ends the session sends
                // its reason (`send_close_notice`) right before closing.
                return Err(match envelope.body {
                    Response::Error(reason) => TcpError::owner_closed(&reason.message),
                    _ => TcpError::new("invalid unsolicited response"),
                });
            }
            if self.reactor.control.is_none_or(|(id, _)| id != envelope.id) {
                return Err(TcpError::new("unknown or duplicate response ID"));
            }
            if self.reactor.control_result.is_some() {
                return Err(TcpError::new("duplicate control response"));
            }
            self.reactor.control_result = Some(envelope.body);
        }
        self.reactor.progressed |= self.stream.progress_output()?;
        Ok(())
    }

    /// Ends the wait for the submitted control reply at `bound` at the latest.
    /// A lifecycle request's own budget is longer than the data timeout; a
    /// caller with a deadline of its own hands it down here.
    pub(in crate::distributed::tcp) fn bound_control_reply(&mut self, bound: Instant) {
        if let Some((_, deadline)) = &mut self.reactor.control {
            *deadline = (*deadline).min(bound);
        }
    }
    /// Nonblocking control slot of the live route (and of reactor tests).
    pub(in crate::distributed::tcp) fn submit_control(
        &mut self,
        request: &Request,
        deadline: Instant,
    ) -> Result<bool, TcpError> {
        self.ensure_connection()?;
        if self.reactor.control.is_some() {
            return Ok(false);
        }
        let id = self
            .reactor
            .next_id
            .checked_add(1)
            .ok_or_else(|| TcpError::new("request ID space exhausted"))?;
        let size = self.stream.queue_size(id, request, self.frame_limit)?;
        if Instant::now() >= deadline {
            return Err(wait::admission_deadline(Some(request_kind_name(request))));
        }
        if !self.stream.can_queue(size) {
            return Ok(false);
        }
        let id = self.reactor.allocate_id()?;
        self.stream
            .queue_sized(id, request, self.frame_limit, size)?;
        self.reactor.control = Some((id, deadline));
        self.reactor.control_request = Some(request_kind_name(request));
        Ok(true)
    }

    pub(in crate::distributed::tcp) fn take_control(
        &mut self,
    ) -> Option<Result<Response, TcpError>> {
        let (id, _) = self.reactor.control?;
        if self.reactor.control_result.is_none() || self.stream.output_pending(id) {
            return None;
        }
        let response = self.reactor.control_result.take()?;
        self.reactor.control = None;
        self.reactor.control_request = None;
        Some(match response {
            Response::Error(error) => Err(error.into()),
            response => Ok(response),
        })
    }

    /// Drain the reply of an accepted asynchronous control request before
    /// closing the session, bounded by `deadline`. The owner accepted the
    /// request, so dropping the session now would leave its control queue
    /// with an outstanding request and force sealed recovery. A reply error
    /// still means the owner answered; only an unreceived reply is drained
    /// until the deadline.
    pub(in crate::distributed::tcp) fn drain_control(
        &mut self,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        while let Some((id, _)) = self.reactor.control {
            if self.take_control().is_some() {
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(wait::correlated_deadline(self.reactor.control_request));
            }
            // The drain owns the shutdown window: allow the accepted reply
            // until its deadline rather than the shorter exchange budget.
            self.reactor.control = Some((id, deadline));
            self.progress_correlated_at(now)?;
            if self.take_control().is_some() {
                return Ok(());
            }
            if !self.park_reply(id)? {
                poll_pause(self.reactor.progressed);
            }
        }
        Ok(())
    }
    pub(in crate::distributed::tcp) fn exchange_correlated(
        &mut self,
        request: &Request,
    ) -> Result<Response, TcpError> {
        self.ensure_connection()?;
        self.injected_fault(request)?;
        if self.reactor.control.is_some() {
            return Err(TcpError::new("control exchange already active"));
        }
        let id = self.reactor.allocate_id()?;
        let budget = request.timeout(self.timeout);
        let cap = self.reactor.control_cap.unwrap_or(budget);
        let budget = budget.min(cap);
        let deadline = Instant::now() + budget;
        let queue_size = self.stream.queue_size(id, request, self.frame_limit)?;
        loop {
            if self.stream.can_queue(queue_size) {
                break;
            }
            if Instant::now() >= deadline {
                return Err(wait::admission_deadline(Some(request_kind_name(request))));
            }
            if let Err(error) = self.progress_correlated() {
                self.fail_connection();
                return Err(error);
            }
            poll_pause(self.reactor.progressed);
        }
        self.stream
            .queue_sized(id, request, self.frame_limit, queue_size)?;
        self.reactor.control = Some((id, deadline));
        self.reactor.control_request = Some(request_kind_name(request));
        loop {
            if let Err(error) = self.progress_correlated() {
                self.fail_connection();
                return Err(error);
            }
            if self.reactor.control_result.is_some()
                && !self.stream.output_pending(id)
                && let Some(response) = self.reactor.control_result.take()
            {
                self.reactor.control = None;
                self.reactor.control_request = None;
                return match response {
                    Response::Error(error) => Err(error.into()),
                    response => Ok(response),
                };
            }
            if !self.park_reply(id)? {
                poll_pause(self.reactor.progressed);
            }
        }
    }
}
