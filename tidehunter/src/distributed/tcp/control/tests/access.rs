//! Test control and observation of the control owner and its context.

use super::super::*;

impl ControlOwner {
    /// Cap of one flush barrier, so a test sees the named timeout.
    pub(in crate::distributed::tcp) fn set_flush_barrier_cap_for_test(&self, cap: Duration) {
        // Relaxed: read by the next barrier; tests order it before the request.
        self.shared.hooks.barrier_cap_ms.store(
            u64::try_from(cap.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// Park the next stream request in its worker, before it takes any storage
    /// lock. It holds the append ticket, not the flusher. Returns (entered,
    /// resume).
    pub(in crate::distributed::tcp) fn pause_next_stream_request(
        &self,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, started) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *self.shared.hooks.before_stream_request.lock() = Some(Box::new(move || {
            let _ = entered.send(());
            let _ = released.recv();
        }));
        (started, resume)
    }

    /// The worker that takes the next stream request dies with it, without a
    /// reply.
    pub(in crate::distributed::tcp) fn panic_next_stream_request(&self) {
        *self.shared.hooks.before_stream_request.lock() =
            Some(Box::new(|| panic!("injected control worker death")));
    }

    pub(in crate::distributed::tcp) fn stopped_for_test(&self) -> bool {
        self.shared.queue.lock().stopped
    }

    pub(in crate::distributed::tcp) fn owner_failed_answers(&self) -> u64 {
        self.shared
            .hooks
            .owner_failed_answers
            .load(Ordering::Relaxed)
    }

    pub(in crate::distributed::tcp) fn pending_requests_for_test(&self) -> usize {
        self.shared.queue.lock().requests
    }

    pub(in crate::distributed::tcp) fn exclusive_waits_for_stream(&self) -> bool {
        let queue = self.shared.queue.lock();
        queue.active_appends != 0
            && queue
                .work
                .front()
                .is_some_and(|work| !is_stream_request(&work.request))
    }

    /// Lower the slow-request log threshold, so a test can observe the slow
    /// line without waiting the production threshold.
    pub(in crate::distributed::tcp) fn set_slow_request_threshold_ms_for_test(&self, ms: u64) {
        // Relaxed: a test observes the value through the lines it produces.
        self.shared
            .slow_log_threshold_ms
            .store(ms, Ordering::Relaxed);
    }

    /// Install a sink of the control request log lines, or clear it with
    /// `None`.
    pub(in crate::distributed::tcp) fn set_control_log_sink_for_test(
        &self,
        sink: Option<ControlLogSink>,
    ) {
        *self.shared.hooks.control_log_sink.lock() = sink;
    }

    pub(in crate::distributed::tcp) fn grant_profiles(&self) -> serde_json::Value {
        self.shared.hooks.grant_profiles()
    }

    pub(in crate::distributed::tcp) fn preparer_count(&self) -> usize {
        self.shared.preparers.lock().len()
    }

    /// Owner-wide flush barriers this owner enqueued so far.
    pub(in crate::distributed::tcp) fn flush_barriers_sent(&self) -> u64 {
        self.shared
            .hooks
            .flush_barriers_sent
            .load(Ordering::Relaxed)
    }

    /// Whether an admitted fence is still queued behind earlier work.
    pub(in crate::distributed::tcp) fn queued_fence_for_test(&self) -> bool {
        self.shared
            .queue
            .lock()
            .work
            .iter()
            .any(|work| matches!(&work.request, Request::Fence { .. }))
    }

    /// Whether an admitted live-export request is still queued behind earlier
    /// work.
    pub(in crate::distributed::tcp) fn queued_live_exports_for_test(&self) -> bool {
        self.shared
            .queue
            .lock()
            .work
            .iter()
            .any(|work| matches!(&work.request, Request::OpenLiveExports { .. }))
    }

    /// Join every file preparer after its current step, so an in-process crash
    /// image is taken at a step boundary (journal and configfs agree) rather
    /// than across a running export.
    pub(in crate::distributed::tcp) fn stop_preparers_for_test(&self) {
        let slots = std::mem::take(&mut *self.shared.preparers.lock());
        for slot in slots {
            // A log poisoned by an injected cut still stops its preparer; the
            // join result only reports that poison.
            let _ = self.shared.join_preparer(slot);
        }
    }
}

impl ControlContext {
    /// One request through the handlers, without the control queue.
    pub(in crate::distributed::tcp) fn handle(
        &self,
        request: Request,
        limits: TcpLimits,
    ) -> Result<Response, TcpError> {
        self.handle_draining(0, request, limits, |_| Ok(()))
    }

    /// Install or clear the live-extent control pause.
    pub(in crate::distributed::tcp) fn set_adopt_pause_for_test(&self, pause: Option<AdoptPause>) {
        *self.hooks.adopt_pause.lock() = pause;
    }
}
