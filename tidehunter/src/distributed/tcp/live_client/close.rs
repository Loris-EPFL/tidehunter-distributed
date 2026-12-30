use super::*;
#[cfg(test)]
use crate::distributed::nvmeof::live_metrics::observe;

impl super::Client {
    pub(crate) fn settle_leased_extent(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
        #[cfg(test)]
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
        }
        #[cfg(test)]
        if result.is_ok() && has_extent {
            observe(&self.live_counters, |c| &c.adoption_settle_samples, 1);
        }
        result
    }

    pub(crate) fn close_leased_extent(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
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
            client.wait_closing_extent(false)?;
            client.wait_leased_adoption()?;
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
        if result.is_err() {
            self.live_write_failed = true;
        }
        result
    }
}
