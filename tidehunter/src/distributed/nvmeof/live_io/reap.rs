use super::*;

impl LiveIo {
    pub fn begin_shutdown(&mut self) {
        self.closed = true;
        self.shutdown_at.get_or_insert_with(Instant::now);
        // Remove the wake poll so teardown does not leave it armed. The
        // cancellation CQE is drained by `progress` and is not a request.
        self.cancel_wake_poll();
        // Submit the removal (and any queued request) now; with no request
        // left to drain, `shutdown` would otherwise only drop the ring.
        let _ = self.flush_submissions();
    }

    pub fn progress(&mut self) -> Vec<LiveCompletion> {
        let mut out = Vec::new();
        self.progress_with(|completion| out.push(completion));
        out
    }

    /// Appends completions to the caller's reusable buffer.
    pub(crate) fn progress_into(&mut self, out: &mut Vec<LiveCompletion>) {
        self.progress_with(|completion| out.push(completion));
    }

    pub(crate) fn progress_with(&mut self, on_completion: impl FnMut(LiveCompletion)) {
        self.progress_observed(None, on_completion);
    }

    /// The progress pass right after [`Self::submit_and_wait_reads`]: the
    /// enter's return is when its completions are seen, so this pass reads no
    /// clock of its own for them.
    pub(crate) fn progress_after_enter(&mut self, on_completion: impl FnMut(LiveCompletion)) {
        let observed = self.enter_returned.take();
        self.progress_observed(observed, on_completion);
    }

    fn progress_observed(
        &mut self,
        observed: Option<Instant>,
        mut on_completion: impl FnMut(LiveCompletion),
    ) {
        // One reading for the whole pass: the limits move by a stall up to
        // here, so a stall during the pass is not judged by it.
        let now = observed.or_else(|| (!self.operations.is_empty()).then(Instant::now));
        if let Some(now) = now {
            self.look(now);
        }
        let clock = || now.unwrap_or_else(Instant::now);
        self.hooks.release_held(&mut on_completion);
        self.ensure_wake_poll();
        let _ = self.flush_submissions();
        // Frame CQEs, one wake-poll CQE and one poll-remove CQE can be present
        // in one pass. The wake entries are handled here and are not requests.
        let limit = self.operations.len() + 2;
        let mut resubmitted = false;
        for _ in 0..limit {
            let Some((user_data, result)) = self.ring.next_completion() else {
                break;
            };
            if user_data == WAKE_USER_DATA {
                self.handle_wake_completion(result);
                continue;
            }
            if user_data == WAKE_CANCEL_USER_DATA {
                continue;
            }
            resubmitted |= self.complete_operation(user_data, result, &clock, &mut on_completion);
        }
        // A consumed wake leaves the one-shot poll unarmed. Queue it now, while
        // this pass still owns the ring: the next wait's enter submits it in
        // the same syscall, and the level-triggered eventfd closes the gap.
        self.ensure_wake_poll();
        if resubmitted {
            // Hand the resubmitted pages to the kernel now; a waiter that only
            // reaps would otherwise never see them complete.
            let _ = self.flush_submissions();
        }
        if !self.operations.is_empty() {
            self.enforce_drain_bound(clock());
        }
    }

    /// Moves every limit of this queue by a stall since the last look. No look
    /// for [`STOOD_STILL`] means that the process did not run, so that time is
    /// not time the device took: the limits count only running time, and what
    /// the kernel finished meanwhile is not late.
    pub(crate) fn look(&mut self, now: Instant) {
        let last = self.looked.replace(now);
        let Some(stall) = last
            .map(|last| now.saturating_duration_since(last))
            .filter(|gap| *gap >= STOOD_STILL)
        else {
            return;
        };
        self.stalled += stall;
        for request in self.requests.values_mut() {
            request.deadline += stall;
            request.cancelled_at = request.cancelled_at.map(|at| at + stall);
        }
        self.shutdown_at = self.shutdown_at.map(|at| at + stall);
        self.fatal_at = self.fatal_at.map(|at| at + stall);
    }

    /// Gives every accepted write `deadline` as its limit: its caller granted
    /// the outstanding work a new window, so a write that lands in it is not
    /// late.
    pub(crate) fn retime_writes(&mut self, deadline: Instant) {
        for request in self.requests.values_mut().filter(|request| request.write) {
            request.deadline = deadline;
        }
    }

    /// How long looks found the process standing still, in total.
    pub(crate) fn stalled(&self) -> Duration {
        self.stalled
    }

    /// A thread that asked to sleep from `started` until a completion, at most
    /// `timeout`, and woke at `woke` did not stand still for that sleep: the
    /// last look moves to its end, and only the time beyond it can be a stall.
    pub(crate) fn slept(&mut self, started: Instant, timeout: Duration, woke: Instant) {
        // A stall before the sleep counts, however short the sleep is.
        self.look(started);
        let end = started
            .checked_add(timeout)
            .map_or(woke, |end| woke.min(end));
        self.looked = self.looked.map(|looked| looked.max(end));
    }

    /// Aborts the process when an operation outlives its drain bound: its buffer
    /// cannot be freed while the kernel may still use it.
    pub(super) fn enforce_drain_bound(&self, now: Instant) {
        let expired = |at: Instant| {
            now.checked_duration_since(at)
                .is_some_and(|d| d >= DRAIN_TIMEOUT)
        };
        if self.fatal_at.is_some_and(expired)
            || self.shutdown_at.is_some_and(expired)
            || self
                .requests
                .values()
                .any(|r| expired(r.deadline) || r.cancelled_at.is_some_and(expired))
        {
            eprintln!(
                "live io: {} operations did not retire within the drain bound",
                self.operations.len()
            );
            std::process::abort();
        }
    }

    /// Drains accepted operations and returns their completions; caller must
    /// retain them rather than interpreting a drained write as durable.
    pub fn shutdown(&mut self) -> Vec<LiveCompletion> {
        self.begin_shutdown();
        let mut completed = Vec::new();
        while !self.operations.is_empty() {
            completed.extend(self.progress());
            // Sleep until the next CQE. A failed enter returns at once, so
            // pause then instead of spinning until the drain bound.
            if !self.operations.is_empty() && self.wait(Duration::from_millis(10)).is_err() {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        completed
    }
}
