use super::*;

impl Client {
    /// One resume, retried once when its own reconnect or queue reopen fails
    /// transiently and the episode deadline has not passed.
    ///
    /// The first attempt's error is never dropped. When the retry ran, the
    /// episode reports both when they differ; when both attempts met the same
    /// message, one copy already names both. When the live budget is already
    /// spent, the retry is skipped: it could only be refused by the connect
    /// pre-check before any I/O, and that refusal would hide the first cause.
    /// `ceiling` is the absolute episode bound; each step re-reads the lease.
    pub(in super::super) fn resume_episode(
        &mut self,
        kind: BreakKind,
        ceiling: Instant,
    ) -> Result<(), TcpError> {
        let mut attempt = 1;
        let mut first_error: Option<TcpError> = None;
        loop {
            if let Some(counters) = &self.live_counters {
                counters.record_resume_attempt();
            }
            self.live_leased.hooks.attempt_started(attempt);
            let result = self.resume_once(kind, ceiling, MAX_RESUME_ATTEMPTS + 1 - attempt);
            self.live_leased.hooks.attempt_finished();
            match result {
                Ok(()) => return Ok(()),
                Err(error) => match first_error.take() {
                    Some(first) => {
                        // The second attempt's failure must not hide the first.
                        if first.to_string() == error.to_string() {
                            return Err(self.episode_error(error, ceiling));
                        }
                        // A terminal verdict from the retry must not be labelled
                        // with the retryable class of the first attempt.
                        let kind = if is_transient_break(&error) {
                            first.kind()
                        } else {
                            error.kind()
                        };
                        return Err(self.episode_error(
                            TcpError::with_kind(
                                kind,
                                format!("attempt 1: {first}; attempt 2: {error}"),
                            ),
                            ceiling,
                        ));
                    }
                    None if attempt < MAX_RESUME_ATTEMPTS && is_transient_break(&error) => {
                        // A retry with no budget left is the one doomed case:
                        // the session setup pre-check refuses it before any
                        // I/O and replaces this cause with that refusal. The
                        // live lease and the ceiling stay the authority; this
                        // check never extends either.
                        if self.resume_remaining_budget(ceiling).is_zero() {
                            return Err(self.episode_error(
                                TcpError::with_kind(
                                    error.kind(),
                                    format!("attempt 1: {error}; attempt 2 skipped: budget spent"),
                                ),
                                ceiling,
                            ));
                        }
                        attempt += 1;
                        first_error = Some(error);
                    }
                    None => return Err(self.episode_error(error, ceiling)),
                },
            }
        }
    }

    fn resume_once(
        &mut self,
        kind: BreakKind,
        ceiling: Instant,
        attempts_left: u32,
    ) -> Result<(), TcpError> {
        // Step 1: a fresh control session on the same authenticated route.
        let started = Instant::now();
        let rebuilt = self.rebuild_session(ceiling, attempts_left);
        self.resume_step(ResumeStep::Session, ceiling, started, rebuilt)?;
        self.live_leased.hooks.resume_step_done();
        // Step 2: only the state the old session owned is reset. The flight
        // deque, the receipts and the leased replies belong to the worker.
        // Remember a dropped prelease before clearing it: a close needs the
        // successor grant the owner may already have reserved.
        let dropped_prelease = self
            .live_leased
            .pending
            .is_some_and(|pending| pending.target == PendingTarget::Prelease);
        self.live_leased.pending = None;
        self.live_leased.pending_started = None;
        // The break is not adoption queue time: a request armed before it
        // submits after the resume without charging the resume to its wait.
        self.live_leased.pending_intent = None;
        self.live_leased.hooks.resume_step_done();
        // Step 3: the owner is the oracle for each extent's real frontier. The
        // probe declares `through = adopted.end`, which is always at or below
        // the owner's frontier, so the owner answers from memory without a scan.
        // Both probe sub-steps below log the probe bound; start from a clean
        // flag so the reharvest never reads a previous attempt's refusal.
        self.live_leased.probe_bound_lease = false;
        if dropped_prelease {
            let started = Instant::now();
            let reharvest = self.reharvest_dropped_prelease(ceiling);
            self.resume_step(ResumeStep::Probe, ceiling, started, reharvest)?;
        }
        let started = Instant::now();
        let probe = self.probe_leased_extents(ceiling);
        self.resume_step(ResumeStep::Probe, ceiling, started, probe)?;
        self.live_leased.hooks.resume_step_done();
        // Step 4: rebuild the data path, or keep a live queue as it is.
        let started = Instant::now();
        let data = self.resume_data_step(kind, ceiling);
        self.resume_step(ResumeStep::Data, ceiling, started, data)?;
        self.live_leased.hooks.resume_step_done();
        // Step 5: declare what the owner can now prove, and settle the flights
        // it covers. Nothing is popped and nothing is reordered.
        self.live_leased.hooks.before_declaration();
        let started = Instant::now();
        let declaration = self.declare_resumed_adoption(ceiling);
        self.resume_step(ResumeStep::Declare, ceiling, started, declaration)?;
        self.live_leased.hooks.resume_step_done();
        // Step 7: the lease is the authority on the right to write, and the
        // budget is the bound the caller was promised: neither may have lapsed
        // while the last exchange ran.
        let started = Instant::now();
        let bounded = self.remaining_resume(ceiling).map(|_| ());
        self.resume_step(ResumeStep::Bound, ceiling, started, bounded)?;
        self.live_leased.hooks.resume_step_done();
        Ok(())
    }

    /// Name the step a failed attempt was in and count it by step. The suffix
    /// is stable, so two attempts that fail in the same step with the same
    /// cause still dedup into one message.
    ///
    /// Also logs one line per step: the step name, the request deadline the
    /// step ran under, the live lease remaining, the outcome and the elapsed
    /// time, so a stalled step is visible before any failure is recorded.
    fn resume_step<T>(
        &self,
        step: ResumeStep,
        ceiling: Instant,
        started: Instant,
        result: Result<T, TcpError>,
    ) -> Result<T, TcpError> {
        let now = Instant::now();
        let outcome = match &result {
            Ok(_) => "ok",
            Err(_) => "error",
        };
        // The read-only probe runs under the episode ceiling; every other step
        // is capped by the earlier of the ceiling and the live lease. A probe
        // whose entry lease check refused is bounded by the lease.
        let (bound, deadline) =
            if matches!(step, ResumeStep::Probe) && !self.live_leased.probe_bound_lease {
                ("probe_ceiling", ceiling)
            } else {
                ("lease", self.resume_bound(ceiling))
            };
        eprintln!(
            "resume step={} partition={} t={} bound={} deadline_ms={} lease_remaining_ms={} elapsed_ms={} outcome={}",
            step.name(),
            self.expected.partition,
            wall_clock_ms(),
            bound,
            millis(deadline.saturating_duration_since(now)),
            self.lease_validity.as_ref().map_or(0, |validity| {
                millis(validity.admitted_until().saturating_duration_since(now))
            }),
            millis(started.elapsed()),
            outcome,
        );
        match result {
            Ok(value) => Ok(value),
            Err(error) => {
                if let Some(counters) = &self.live_counters {
                    counters.record_resume_failed_step(step.index());
                }
                Err(TcpError::with_kind(
                    error.kind(),
                    format!("{error}; resume step {}", step.name()),
                ))
            }
        }
    }

    /// The episode numbers a resume failure reports once, on the error that
    /// leaves [`Self::resume_episode`]: the budget and the live lease remaining
    /// at that moment. They are not part of a per-step message, so the same
    /// failure in two attempts still has one stable text.
    fn episode_error(&self, error: TcpError, ceiling: Instant) -> TcpError {
        let now = Instant::now();
        let budget_ms = millis(ceiling.saturating_duration_since(now));
        let lease_remaining_ms = self.lease_validity.as_ref().map_or(0, |validity| {
            millis(validity.admitted_until().saturating_duration_since(now))
        });
        TcpError::with_kind(
            error.kind(),
            format!("{error}; budget_ms {budget_ms} lease_remaining_ms {lease_remaining_ms}"),
        )
    }

    /// The data step: drop the dead queue, or keep a live queue and give its
    /// outstanding work one more window.
    fn resume_data_step(&mut self, kind: BreakKind, ceiling: Instant) -> Result<(), TcpError> {
        match kind {
            BreakKind::Data => {
                self.detach_live_queue()?;
                // A cached lease and its namespace are the ones that just
                // failed. Evict them before any open, so it reconnects through
                // the registry instead of reusing the dead controller.
                self.evict_lost_controllers(ceiling)?;
                // It comes here only with every write completed, so there is
                // nothing to rewrite.
                Ok(())
            }
            BreakKind::Session => {
                self.retime_leased_work();
                Ok(())
            }
        }
    }
}
