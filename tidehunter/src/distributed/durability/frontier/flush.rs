//! Flushing several owners at once.

use super::{Frontier, FrontierError};
use std::sync::Arc;
use std::time::Instant;

/// The first owner whose flush failed, as an index into the slice given to
/// [`flush_all`].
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

/// Request a sync on every owner, then wait for all of them against one shared deadline.
///
/// Every owner's syncer starts before the first wait begins, so the fsyncs run in parallel
/// and the total time is the slowest owner, not the sum. Each owner's flush covers
/// everything in its appended frontier when its sync was requested, so the call covers no
/// write that is not yet published there. A failing owner does not stop the others.
pub fn flush_all(owners: &[Arc<Frontier>], deadline: Option<Instant>) -> Result<(), FlushAllError> {
    let tickets: Vec<_> = owners.iter().map(|owner| owner.request_sync()).collect();
    // A fold, not `try_for_each`: the healthy owners are waited for after a failure.
    owners.iter().zip(tickets).enumerate().fold(
        Ok(()),
        |first, (owner, (frontier, ticket))| {
            let waited = ticket.and_then(|end| frontier.wait_flush(end, deadline));
            first.and(
                waited
                    .map(drop)
                    .map_err(|error| FlushAllError { owner, error }),
            )
        },
    )
}
