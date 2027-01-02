use super::*;

impl LiveIo {
    /// Submit every queued SQE and wait up to `timeout` for `wait_nr`
    /// completions, with one timed enter.
    pub(crate) fn submit_and_wait_reads(
        &mut self,
        wait_nr: usize,
        timeout: Duration,
    ) -> Result<bool, LiveIoError> {
        if self.closed || self.fatal_at.is_some() {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        let pending = self.ring.queued();
        let started = Instant::now();
        let result = match self.hooks.waiting_enter(&mut self.ring) {
            Some(result) => result,
            None => {
                let wait_nr = u32::try_from(wait_nr)
                    .map_err(|_| LiveIoError::Invalid("wait count overflow"))?;
                self.ring.submit_and_wait_n_timeout(wait_nr, timeout)
            }
        };
        let returned = Instant::now();
        self.account_submissions(pending, started);
        self.slept(started, timeout, returned);
        self.enter_returned = Some(returned);
        self.settle_wait(result)
    }

    /// Submit queued SQEs and sleep until a CQE or the timeout.
    /// Does not harvest completions; `progress` retains that responsibility.
    pub fn wait(&mut self, timeout: Duration) -> Result<bool, LiveIoError> {
        if self.abandoned {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        let pending = self.ring.queued();
        let started = Instant::now();
        // A refused enter leaves its SQEs queued, as a failed submit does: it
        // is a submission error and not a wait timeout.
        let result = match self.hooks.wait_enter() {
            Some(result) => result,
            None => self.ring.submit_and_wait_n_timeout(1, timeout),
        };
        self.account_submissions(pending, started);
        self.slept(started, timeout, Instant::now());
        self.settle_wait(result)
    }

    /// Whether a timed wait left a completion to harvest. A timeout or a
    /// transient refusal left none; any other error fails the queue.
    fn settle_wait(&mut self, result: io::Result<usize>) -> Result<bool, LiveIoError> {
        match result {
            Ok(_) => Ok(self.completion_ready()),
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(libc::ETIME | libc::EINTR | libc::EBUSY | libc::EAGAIN)
                ) =>
            {
                Ok(false)
            }
            Err(error) => {
                self.mark_submission_error(&error);
                Err(LiveIoError::Io(error))
            }
        }
    }

    /// Flush a leased writer's SQE without waiting for its CQE. False means a
    /// transient submit left work queued; the caller retains ownership and retries.
    pub(crate) fn submit_pending_write(&mut self) -> Result<bool, LiveIoError> {
        self.flush_submissions()?;
        Ok(self.ring.queued() == 0)
    }

    /// Hands queued SQEs to the kernel. A transient EBUSY/EINTR leaves any
    /// unconsumed SQEs queued for the next call.
    pub(super) fn flush_submissions(&mut self) -> Result<(), LiveIoError> {
        let pending = self.ring.queued();
        if pending == 0 || self.abandoned {
            return Ok(());
        }
        let started = Instant::now();
        let result = match self.hooks.submit_enter() {
            Some(result) => result,
            None => self.ring.submit(),
        };
        self.account_submissions(pending, started);
        if let Err(error) = result {
            if matches!(
                error.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
            ) || error.raw_os_error() == Some(libc::EBUSY)
            {
                return Ok(());
            }
            self.mark_submission_error(&error);
            return Err(LiveIoError::Io(error));
        }
        Ok(())
    }

    fn account_submissions(&mut self, pending: usize, started: Instant) {
        // Even ETIME/EINTR may follow consumed SQEs. With no SQPOLL and one
        // queue owner, the SQ head gives the exact number consumed by this enter.
        let submitted = pending - self.ring.queued();
        let mut requests = 0u64;
        for _ in 0..submitted {
            let Some(token) = self.queued.pop_front() else {
                eprintln!("live io: submitted SQE has no queued token");
                std::process::abort()
            };
            if token == WAKE_USER_DATA {
                // Armed at push time; the CQE handler clears it.
                continue;
            }
            if token == WAKE_CANCEL_USER_DATA {
                continue;
            }
            requests += 1;
            let Some(op) = self.operations.get_mut(&token) else {
                eprintln!("live io: queued token {token} has no operation");
                std::process::abort()
            };
            op.submitted = Some(started);
            self.hooks.sqe_submitted(op.write);
        }
        // Wake-poll entries are not data submissions.
        self.stats.note_enter(requests);
    }

    fn mark_submission_error(&mut self, error: &io::Error) {
        self.stats.note_error();
        self.fatal_at.get_or_insert_with(Instant::now);
        self.submit_failure
            .get_or_insert_with(|| (error.kind(), error.to_string()));
        for request in self.requests.values_mut() {
            if request.error.is_none() {
                request.error = Some(if request.write {
                    LiveIoError::UnknownWrite
                } else {
                    LiveIoError::Io(io::Error::new(error.kind(), error.to_string()))
                });
            }
        }
    }
}
