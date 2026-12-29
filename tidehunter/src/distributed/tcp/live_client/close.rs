use super::*;

impl super::Client {
    pub(crate) fn settle_leased_extent(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
        let started = Instant::now();
        let has_extent = self.live_leased.current.is_some();
        // The sequence is idempotent, so a transient break resumes once and
        // runs it again from the owner's real frontier.
        let result = self.leased_step(BreakKind::Session, "settle_extent", |client| {
            client
                .drain_leased_flights(released)
                .and_then(|()| client.wait_closing_extent(false))
                .and_then(|()| client.adopt_leased_sync(false))
        });
        if result.is_err() {
            self.live_write_failed = true;
        } else if has_extent && let Some(counters) = &self.live_counters {
            counters.record_timing(
                LiveTimingStage::AdoptionSettle,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                1,
            );
        }
        // The settle owns the control slot: a queued adoption intent is moot.
        self.live_leased.pending_intent = None;
        result
    }

    pub(crate) fn close_leased_extent(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
        self.close_leased_extent_inner(released, false)
    }

    /// The close of a checkpoint or lifecycle control request. It records how
    /// long the request waited for a pending asynchronous adoption, so a control
    /// stall can be attributed to adoption instead of to its own work.
    pub(crate) fn close_leased_extent_for_control(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
        self.close_leased_extent_inner(released, true)
    }

    pub(super) fn close_leased_extent_inner(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
        control_wait: bool,
    ) -> Result<(), super::TcpError> {
        // One measurement per close: the first pass stamps it, so a resumed
        // second pass counts nothing rather than the wait twice.
        let mut adoption_wait = None;
        let mut counted = false;
        let close_deadline = self
            .live_leased
            .close_deadline
            .unwrap_or_else(|| Instant::now() + self.timeout);
        // Every queue open of this close, a resumed one included, retries a
        // refused connect no longer than the close.
        let outer_deadline = self.live_leased.close_deadline.replace(close_deadline);
        let result = self.leased_step(BreakKind::Session, "close_extent", |client| {
            client.ensure_leased_healthy()?;
            client.drain_leased_flights(released)?;
            if control_wait
                && !counted
                && (client.live_leased.pending.is_some() || client.live_leased.closing.is_some())
            {
                adoption_wait = Some(Instant::now());
                counted = true;
            }
            let adoption_wait = adoption_wait.take();
            client.wait_closing_extent(false)?;
            client.wait_leased_adoption()?;
            if let (Some(started), Some(counters)) = (adoption_wait, &client.live_counters) {
                counters.record_control_adoption_wait(super::elapsed_ns(started));
            }
            // A resumed close can have retired Current already. The successor
            // is independent: the owner promoted the harvested prelease when it
            // applied that close, so leaving `next` installed here would
            // abandon an open extent and fail the next lease.
            let needs_skip = client.live_leased.current.as_ref().is_some_and(|current| {
                debug_assert!(
                    current.queue_bound || current.written_end == current.lease.extent.start,
                    "an extent wrote bytes without binding its queue"
                );
                current.cursor() != current.lease.extent.end
                    && (current.queue_bound || current.written_end != current.lease.extent.start)
            });
            if needs_skip {
                // The ring is empty here, so `write_leased_skip` reaps its marker
                // before this close declares the prefix below it. Only a written
                // extent has a queue (or rebinds a released one): a never-bound
                // extent is closed by control adoption with through=start.
                client.ensure_leased_queue_until(close_deadline)?;
                client.write_leased_skip()?;
            }
            if client.live_leased.current.is_some() {
                client.adopt_leased_sync(true)?;
            }
            if let Some(next) = client.live_leased.next.take() {
                client.live_leased.install(next, &client.expected);
                // A preleased successor has never been bound: close it by
                // control adoption with through=start and no skip frame.
                client.adopt_leased_sync(true)?;
            }
            Ok(())
        });
        self.live_leased.close_deadline = outer_deadline;
        // The close owns the control slot: a queued adoption intent is moot.
        self.live_leased.pending_intent = None;
        if result.is_err() {
            self.live_write_failed = true;
        }
        result
    }
}
