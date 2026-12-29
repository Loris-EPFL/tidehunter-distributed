//! Flushing several owners at once.

use super::{Frontier, FrontierError};
use std::sync::Arc;
use std::time::Instant;

/// One owner that can be asked to make everything it has appended durable.
/// The two phases let [`flush_all`] start every owner before it waits for any.
pub trait FlushTarget {
    /// What `begin_flush` hands to `finish_flush`.
    type Ticket;

    /// Request a sync of everything appended now. Must not block on the sync itself.
    fn begin_flush(&self) -> Result<Self::Ticket, FrontierError>;

    /// Wait for the sync and return the owner's synced frontier.
    fn finish_flush(
        &self,
        ticket: Self::Ticket,
        deadline: Option<Instant>,
    ) -> Result<u64, FrontierError>;
}

impl FlushTarget for Frontier {
    type Ticket = u64;

    fn begin_flush(&self) -> Result<u64, FrontierError> {
        self.request_sync()
    }

    fn finish_flush(&self, ticket: u64, deadline: Option<Instant>) -> Result<u64, FrontierError> {
        self.wait_flush(ticket, deadline)
    }
}

impl<T: FlushTarget + ?Sized> FlushTarget for Arc<T> {
    type Ticket = T::Ticket;

    fn begin_flush(&self) -> Result<Self::Ticket, FrontierError> {
        (**self).begin_flush()
    }

    fn finish_flush(
        &self,
        ticket: Self::Ticket,
        deadline: Option<Instant>,
    ) -> Result<u64, FrontierError> {
        (**self).finish_flush(ticket, deadline)
    }
}

/// Per-owner outcome of [`flush_all`], in the order of the input slice.
#[derive(Debug)]
pub struct FlushReport {
    pub owners: Vec<Result<u64, FrontierError>>,
}

/// The first failing owner of a [`FlushReport`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FlushAllError {
    pub owner: usize,
    pub error: FrontierError,
}

impl std::fmt::Display for FlushAllError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "flush of owner {} failed: {}", self.owner, self.error)
    }
}

impl std::error::Error for FlushAllError {}

impl FlushReport {
    /// The synced frontier of every owner, or the first failure.
    pub fn into_synced(self) -> Result<Vec<u64>, FlushAllError> {
        self.owners
            .into_iter()
            .enumerate()
            .map(|(owner, result)| result.map_err(|error| FlushAllError { owner, error }))
            .collect()
    }
}

/// Request a sync on every owner, then wait for all of them against one shared deadline.
///
/// Every owner's syncer starts before the first wait begins, so the fsyncs run in parallel
/// and the total time is the slowest owner, not the sum. Each owner's flush covers
/// everything in its appended frontier when `begin_flush` was called, so the call
/// covers no write that is not yet published there. A failing owner does not stop the
/// others; the report holds one result per owner.
pub fn flush_all<T: FlushTarget>(owners: &[T], deadline: Option<Instant>) -> FlushReport {
    let tickets: Vec<_> = owners.iter().map(FlushTarget::begin_flush).collect();
    let owners = owners
        .iter()
        .zip(tickets)
        .map(|(owner, ticket)| ticket.and_then(|ticket| owner.finish_flush(ticket, deadline)))
        .collect();
    FlushReport { owners }
}
