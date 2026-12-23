//! Readiness waits for a reply on the two reactor loops: the owner session
//! (`serve_session`) while its requests run on the control workers, and the
//! client (`Client::exchange_correlated`) while its request runs on the owner.
//! Primitives and the design reference are in `progress_wait`.
//!
//! Each loop keeps its single owner of transport, CQ and frame state; no thread,
//! queue, shared CQ consumer or lock is added. A loop waits only when its sweep
//! made no progress and no local work can need another sweep. Under
//! `PollingPolicy::Busy` only the durable-progress long poll waits.
use super::super::progress_wait::{CompletionNotify, CompletionWake, WaitSet, WakeFd, Woke};
use super::*;

#[cfg(test)]
#[path = "reactor_wait_tests.rs"]
mod tests;

/// The idle wait chosen for one drained session sweep.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum IdleWait {
    /// No wait: active work or a policy that does not park.
    Skip,
    /// Wait for readiness until this deadline.
    Until(Instant),
    /// Wait for readiness until socket, shutdown or database close wakes it.
    Forever,
}

/// A control exchange that spent its budget is a typed timeout: an idempotent
/// request may be repeated, and no caller poisons on it. `name` is the stable
/// request-kind name of the exchange that spent the budget, so the error names
/// the request; `None` keeps the unnamed form.
pub(super) fn correlated_deadline(name: Option<&'static str>) -> TcpError {
    let message = "remote operation deadline expired";
    TcpError::with_kind(
        io::ErrorKind::TimedOut,
        match name {
            Some(name) => format!("{message} ({name})"),
            None => message.to_owned(),
        },
    )
}

/// The output-admission budget is spent before the request was sent: nothing
/// entered the output queue, so the typed timeout is retry-safe. `name` is the
/// stable request-kind name of the request that was never admitted.
pub(super) fn admission_deadline(name: Option<&'static str>) -> TcpError {
    let message = "control output admission deadline expired";
    TcpError::with_kind(
        io::ErrorKind::TimedOut,
        match name {
            Some(name) => format!("{message} ({name})"),
            None => message.to_owned(),
        },
    )
}

impl Session {
    /// No buffered input or output that a readiness wait could leave unprocessed:
    /// every frame retired (so no write interest), no decrypted plaintext pending
    /// and no observed peer close. A partial frame or TLS record needs more
    /// socket bytes, which is exactly what the wait observes.
    fn wait_quiet(&self) -> bool {
        self.output.is_empty()
            && !self.wants_tls_write()
            && self.plaintext_pending == 0
            && !self.peer_closed
    }

    /// Adds this session's transport readiness to `set`. `Ok(false)`: the OFI
    /// provider has queued work (`fi_trywait` returned `-FI_EAGAIN`) or the
    /// endpoint is not quiescent; the caller returns to its normal progress.
    /// The idle wait for a drained session. For TCP, an initialized session
    /// waits without a deadline on its socket and stop wakes; an initial
    /// handshake or partial frame keeps its I/O deadline. A fabric session
    /// keeps the provider's bounded CQ wait.
    pub(super) fn idle_wait(
        &self,
        limits: TcpLimits,
        progressed: bool,
        work_pending: bool,
        initialized: bool,
        idle_since: Instant,
    ) -> IdleWait {
        if limits.polling != PollingPolicy::Adaptive
            || progressed
            || work_pending
            || !self.output.is_empty()
            || self.wants_tls_write()
            || self.plaintext_pending != 0
            || self.peer_closed
        {
            return IdleWait::Skip;
        }
        if self.is_fabric() {
            if !initialized || self.input_started.is_some() || !self.supports_fabric_idle_wait() {
                return IdleWait::Skip;
            }
            return IdleWait::Until(Instant::now() + IDLE_SHUTDOWN_CHECK_INTERVAL);
        }
        let handshake = (!initialized).then(|| idle_since + limits.io_timeout);
        let partial = self.input_started.map(|began| began + limits.io_timeout);
        match (handshake, partial) {
            (Some(left), Some(right)) => IdleWait::Until(left.min(right)),
            (Some(deadline), None) | (None, Some(deadline)) => IdleWait::Until(deadline),
            (None, None) => IdleWait::Forever,
        }
    }

    /// Wait until the socket is readable, shutdown stops, or the database
    /// closes. Descriptors are armed first, then the stop flag is checked,
    /// then poll runs: a stop before the check ends the wait; a later stop
    /// signals the armed wake descriptor.
    pub(super) fn wait_idle(
        &mut self,
        deadline: Option<Instant>,
        shutdown: &ServeShutdown,
        close: &WakeFd,
        profile: Option<&mut ConnectionProfile>,
    ) -> Result<bool, TcpError> {
        if !self.wait_quiet() {
            return Ok(false);
        }
        let mut set = WaitSet::new_until(deadline);
        set.socket(&self.sock.socket)?;
        set.stop(shutdown.wake())?;
        set.stop(close)?;
        if shutdown.is_stopped() {
            return Ok(false);
        }
        let began = profile.as_ref().map(|_| Instant::now());
        if set.wait().map_err(TcpError::wait_unavailable)? == Woke::Transport {
            self.check_control_peer(true)?;
        }
        if let Some(profile) = profile {
            profile.polling.idle_wait_calls += 1;
            profile.polling.idle_wait_ns += began.map_or(0, elapsed_ns);
        }
        Ok(true)
    }

    fn add_transport(&mut self, set: &mut WaitSet) -> Result<bool, TcpError> {
        #[cfg(feature = "experimental-fabric")]
        if let Some(endpoint) = self.sock.fabric.as_mut() {
            // `OwnerProgress::refusal` keeps an owner endpoint without a wait fd
            // out of here; a lost capability (`Unsupported` or a fatal arm) is a
            // transport error of this session.
            return set.armed_cq(endpoint.arm_wait_fd(), &self.sock.socket);
        }
        set.socket(&self.sock.socket)?;
        Ok(true)
    }

    /// Whether [`Self::add_transport`] can watch this transport at all: an OFI
    /// endpoint without a completion queue wait fd cannot.
    fn can_wait(&self) -> bool {
        #[cfg(feature = "experimental-fabric")]
        if let Some(endpoint) = self.sock.fabric.as_ref() {
            return endpoint.has_wait_fd();
        }
        true
    }
}

/// Owner-session waits for the replies of its control workers.
pub(super) struct OwnerProgress<'a> {
    /// The listener's level-triggered shutdown wake. Never drained here.
    shutdown: &'a WakeFd,
    close: &'a WakeFd,
    completion: CompletionWake,
    /// The outstanding durable-progress poll of this session. It waits under
    /// either polling policy, and the test instrumentation follows it.
    long_poll: Option<u64>,
}

impl<'a> OwnerProgress<'a> {
    pub(super) fn new(node: &'a StorageNode, shutdown: &'a ServeShutdown) -> Self {
        #[cfg_attr(not(test), allow(unused_mut))]
        let mut completion = CompletionWake::new();
        #[cfg(test)]
        {
            completion.hook = node.progress_wait_hook.lock().clone();
        }
        Self {
            shutdown: shutdown.wake(),
            close: &node.close_wake,
            completion,
            long_poll: None,
        }
    }

    /// Start of a sweep, before the completion inbox is harvested: a racing
    /// producer is then either harvested or leaves the eventfd readable. Under
    /// `Busy` only a long poll signals it.
    pub(super) fn begin_sweep(&self, polling: PollingPolicy) -> Result<(), TcpError> {
        if polling == PollingPolicy::Busy && self.long_poll.is_none() {
            return Ok(());
        }
        self.completion.consume()
    }

    /// The wake `request` signals after it published its reply. Under `Busy`
    /// the session sweeps instead of waiting, except for a long poll.
    pub(super) fn notify(
        &mut self,
        polling: PollingPolicy,
        request: &Request,
    ) -> Result<Option<CompletionNotify>, TcpError> {
        if polling == PollingPolicy::Busy && !matches!(request, Request::DurableProgress { .. }) {
            return Ok(None);
        }
        self.completion.notify().map(Some)
    }

    /// A durable-progress poll this session cannot park without spinning: its
    /// OFI endpoint has no CQ wait fd. The session refuses the poll before
    /// control admission with a correlated `Response::Error` (an existing
    /// variant) and stays open, so the coordinator can tell this refusal from
    /// peer loss (`TcpError::is_wait_unavailable`) and stop selecting the route.
    pub(super) fn refusal(stream: &Session, request: &Request) -> Option<String> {
        #[cfg(feature = "experimental-fabric")]
        if matches!(request, Request::DurableProgress { .. })
            && let Some(endpoint) = stream.sock.fabric.as_ref()
            && !endpoint.has_wait_fd()
        {
            let provider = endpoint.provider_info();
            return Some(format!(
                "{}: owner provider {} has no completion queue wait fd ({})",
                super::super::progress_wait::WAIT_UNAVAILABLE,
                provider.provider,
                provider.geometry.cq_wait
            ));
        }
        #[cfg(not(feature = "experimental-fabric"))]
        let _ = (stream, request);
        None
    }

    /// The control owner admitted durable-progress request `id`.
    pub(super) fn submitted(&mut self, id: u64) {
        self.long_poll = Some(id);
    }

    /// The session harvested the completion of request `id`.
    pub(super) fn completed(&mut self, id: u64) {
        if self.long_poll == Some(id) {
            self.long_poll = None;
            #[cfg(test)]
            if let Some(hook) = &self.completion.hook {
                hook.completed(id);
            }
        }
    }

    /// End of a sweep. Returns `true` when the sweep ended in a readiness wait;
    /// `false` keeps the session's ordinary idle or active path (including an
    /// OFI CQ that could not be armed now). `quiet`: no held, deferred or
    /// queued request. `workers`: requests on the control workers. Each of them
    /// signals the completion eventfd after it published its reply, so when
    /// every pending request is on a worker, only such a reply, the peer, a
    /// stop or the earliest request deadline can give this session work. Under
    /// `Busy` the only wait is for a long poll that is alone on the workers:
    /// no other reply signals.
    #[allow(
        clippy::too_many_arguments,
        reason = "the sweep's own locals, read once each"
    )]
    pub(super) fn park(
        &mut self,
        stream: &mut Session,
        progressed: bool,
        quiet: bool,
        workers: usize,
        polling: PollingPolicy,
        pending: &HashMap<u64, ServerPending>,
        profile: Option<&mut ConnectionProfile>,
    ) -> Result<bool, TcpError> {
        if polling == PollingPolicy::Busy && (self.long_poll.is_none() || workers != 1) {
            return Ok(false);
        }
        #[cfg(test)]
        if self.long_poll.is_some()
            && let Some(hook) = &self.completion.hook
        {
            hook.sweep(progressed);
            if !hook.readiness_enabled() {
                return Ok(false);
            }
        }
        if progressed
            || !quiet
            || workers == 0
            // A reply that is queued or waits for output credit has no worker.
            || pending.len() != workers
            || !stream.wait_quiet()
            // A partial request frame keeps its own I/O deadline on the active
            // path; our clients send nothing while they wait for a reply.
            || stream.input_started.is_some()
            || !stream.can_wait()
        {
            return Ok(false);
        }
        let (Some(completion), Some(deadline)) = (
            self.completion.fd(),
            pending.values().map(|request| request.deadline).min(),
        ) else {
            return Ok(false);
        };
        // The owner deadline backs up a long poll's own reply at its deadline.
        let mut set = WaitSet::new(deadline);
        if !stream.add_transport(&mut set)? {
            return Ok(false);
        }
        set.completion(completion)?;
        set.stop(self.shutdown)?;
        set.stop(self.close)?;
        #[cfg(test)]
        if let Some(id) = self.long_poll {
            set.instrument(self.completion.hook.as_ref(), id);
        }
        let began = profile.as_ref().map(|_| Instant::now());
        // Every outcome sweeps again: shutdown is the loop condition, a
        // completion is harvested, transport readiness is read, and an expired
        // deadline is reported by the deadline checks.
        if set.wait().map_err(TcpError::wait_unavailable)? == Woke::Transport {
            // An OFI liveness socket is readable only at peer close or on
            // unexpected data; check it now, not after its periodic interval.
            stream.check_control_peer(true)?;
        }
        if let Some(profile) = profile {
            profile.polling.idle_wait_calls += 1;
            profile.polling.idle_wait_ns += began.map_or(0, elapsed_ns);
        }
        Ok(true)
    }
}

impl Client {
    /// Wait for readiness instead of the active pause while control request
    /// `id` awaits its reply, at most until the exchange deadline. Returns
    /// `true` when this sweep ended in a wait, `false` when local work
    /// remains, the policy is Busy or the transport cannot be watched. The stop
    /// wake of a progress client ends the exchange with an error; it never
    /// certifies or skips anything.
    pub(super) fn park_reply(&mut self, id: u64) -> Result<bool, TcpError> {
        match self.wait_reply(id) {
            Ok(Some(Woke::Stop)) => {
                self.fail_connection();
                Err(TcpError::new(
                    "durable progress wait stopped: the coordinator poller is stopping",
                ))
            }
            Ok(parked) => Ok(parked.is_some()),
            Err(error) => {
                self.fail_connection();
                Err(error)
            }
        }
    }

    fn wait_reply(&mut self, id: u64) -> Result<Option<Woke>, TcpError> {
        #[cfg(test)]
        if let Some(hook) = self
            .progress_wait
            .as_ref()
            .and_then(|wait| wait.hook.as_ref())
        {
            hook.sweep(self.reactor.progressed);
            if !hook.readiness_enabled() {
                return Ok(None);
            }
        }
        // A progress client's exchange exists to wait, under either policy. Its
        // owner refuses the poll when the transport cannot be watched.
        if self.progress_wait.is_none()
            && (self.polling == PollingPolicy::Busy || !self.stream.can_wait())
        {
            return Ok(None);
        }
        let Some((control, deadline)) = self.reactor.control else {
            return Ok(None);
        };
        if control != id
            || self.reactor.progressed
            || self.reactor.control_result.is_some()
            || !self.stream.wait_quiet()
        {
            return Ok(None);
        }
        let mut set = WaitSet::new(deadline);
        if !self.stream.add_transport(&mut set)? {
            return Ok(None);
        }
        if let Some(wait) = &self.progress_wait {
            set.stop(&wait.stop)?;
            #[cfg(test)]
            set.instrument(wait.hook.as_ref(), id);
        }
        let woke = set.wait().map_err(TcpError::wait_unavailable)?;
        if woke == Woke::Transport {
            self.stream.check_control_peer(true)?;
        }
        Ok(Some(woke))
    }

    /// Whether this session's transport has a descriptor a wait can watch.
    pub(crate) fn session_can_wait(&self) -> bool {
        self.stream.can_wait()
    }

    /// Park until the pending correlated session exchange's reply or `wake_fd`
    /// becomes readable, bounded only by that exchange's existing deadline.
    /// `Ok(false)` means the session is not quiet (buffered output or a
    /// transport without a wait fd), so the caller must progress instead of
    /// parking.
    pub(crate) fn wait_session_reply_or_wake(
        &mut self,
        wake_fd: std::os::fd::RawFd,
    ) -> Result<bool, TcpError> {
        let Some((_, deadline)) = self.reactor.control else {
            return Ok(false);
        };
        if !self.stream.wait_quiet() {
            return Ok(false);
        }
        let mut set = WaitSet::new(deadline);
        let transport = match self.stream.add_transport(&mut set) {
            Ok(transport) => transport,
            Err(error) if error.is_wait_unavailable() => return Ok(false),
            Err(error) => return Err(error),
        };
        if !transport {
            return Ok(false);
        }
        set.wake_fd(wake_fd).map_err(TcpError::wait_unavailable)?;
        match set.wait().map_err(TcpError::wait_unavailable)? {
            Woke::Transport => {
                // A lost peer must resume here as it does in
                // `progress_session`, not end the database.
                if let Err(error) = self.stream.check_control_peer(true) {
                    self.session_failed("session_wait", error)?;
                }
            }
            Woke::Completion => {
                crate::distributed::sys::consume_eventfd(wake_fd).map_err(TcpError::component)?;
            }
            Woke::Stop | Woke::Deadline | Woke::Spurious => {}
        }
        Ok(true)
    }

    /// Test hook: instrument this client's progress-lane waits.
    #[cfg(test)]
    pub(in crate::distributed::tcp) fn instrument_progress_wait(
        &mut self,
        hook: Arc<super::super::progress_wait::WaitHook>,
    ) {
        if let Some(wait) = self.progress_wait.as_mut() {
            wait.hook = Some(hook);
        }
    }
}
