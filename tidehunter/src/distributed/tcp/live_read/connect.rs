//! The connect budget and the typed errors of a grant.

use super::{Opened, TcpError, namespace_open_error};
use crate::distributed::nvmeof::live_connect::is_transient_fabrics_rejection;
use std::io;
use std::time::{Duration, Instant};

/// A grant setup that did not produce a grant.
pub(super) enum ConnectError {
    /// The controller pool has no free slot; may clear soon.
    PoolFull(io::Error),
    /// The pool's RDMA resource bound refused the controller before any
    /// fabrics connect. A capacity condition, not a broken subsystem.
    BudgetExhausted(io::Error),
    Failed(TcpError),
}

pub(super) fn failed(error: impl std::fmt::Display) -> ConnectError {
    ConnectError::Failed(TcpError::component(error))
}

/// A setup that hit its deadline or a definitive controller rejection is
/// transient, not a broken ring. Keep the class so the read retries within its
/// deadline without poisoning the read authority. A generic `ConnectionReset`
/// from a control exchange is not a controller rejection.
pub(super) fn failed_io(error: io::Error) -> ConnectError {
    if error.kind() == io::ErrorKind::TimedOut {
        ConnectError::Failed(TcpError::with_kind(error.kind(), error.to_string()))
    } else if crate::distributed::nvmeof::live_pool::controller_budget_exhausted(&error) {
        ConnectError::BudgetExhausted(error)
    } else if is_transient_fabrics_rejection(&error) {
        ConnectError::Failed(TcpError::connect_rejected(error.to_string()))
    } else {
        failed(error)
    }
}

/// The connect budget is spent with the pool still full: a deadline, not a
/// broken ring, so the caller may retry the read.
pub(super) fn pool_deadline(error: io::Error) -> TcpError {
    TcpError::with_kind(io::ErrorKind::TimedOut, error.to_string())
}

/// What a connect for a read that produced no grant means for the read: wait
/// for the pool while the budget lasts, else fail.
pub(super) fn connect_failure(error: ConnectError, deadline: Instant) -> Result<Opened, TcpError> {
    match error {
        ConnectError::PoolFull(_) if Instant::now() < deadline => Ok(Opened::Retry),
        ConnectError::PoolFull(error) => Err(pool_deadline(error)),
        // The pool's RDMA resource bound is a capacity condition: the read
        // fails with its kind.
        ConnectError::BudgetExhausted(error) => {
            Err(TcpError::with_kind(error.kind(), error.to_string()))
        }
        ConnectError::Failed(error) => Err(error),
    }
}

/// The error of a namespace that did not open. A deadline stays one: it says
/// nothing about the namespace.
pub(super) fn namespace_error(error: io::Error) -> TcpError {
    if error.kind() == io::ErrorKind::TimedOut {
        TcpError::with_kind(error.kind(), error.to_string())
    } else {
        namespace_open_error(error)
    }
}

/// The one connect deadline of a request, counted from its first attempt: the
/// call deadline or the connect budget, whichever is earlier. The elapsed
/// connect time is charged once, by `since`, and never subtracted from the call
/// deadline again.
pub(super) fn connect_budget(call: Instant, since: Instant, connect_timeout: Duration) -> Instant {
    call.min(since + connect_timeout)
}

#[cfg(test)]
#[path = "connect_tests.rs"]
mod tests;
