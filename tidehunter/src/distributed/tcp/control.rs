//! One bounded FIFO owner for this node's stream requests and controls.
//!
//! Accepted work owns its payload through completion, drains on shutdown and
//! never runs synchronous WAL I/O on network progress. Stream requests (live
//! extent leases and adoptions, record resolution, durable progress polls)
//! overlap; every other control is an exclusive barrier that first drains the
//! ordered flush queue.

use super::super::durability::DurabilityConfig;
use super::super::durability::frontier::{Frontier, Syncer, flush_all};
use super::super::nvmeof::live_target::Teardown;
use super::super::storage::{LogDurableProgress, PartitionLog};
use super::archive_retirement_wait::{self, StatusWait};
use super::durable_progress::{self, HubSender, PollIdentity, Wake};
use super::inventory::InventoryAccess;
use super::reactor::reply::request_kind_name;
use super::*;
use durable_poll::{DurablePoll, durable_progress_poll};
use parking_lot::Condvar;
use std::collections::VecDeque;
use std::sync::mpsc;
use std::thread::JoinHandle;

mod archive;
mod completion;
mod context;
mod diag;
mod dispatch;
mod durable_poll;
mod flush;
mod hooks;
mod live;
mod owner;
mod publication;
mod queue;
mod run;
mod storage_node;

use completion::{Ticket, release};
use diag::ControlDiag;
use flush::{FlushCommand, fail_queued_flush, flush_run};
#[cfg(test)]
use hooks::{AdoptPause, ControlLogSink};
use hooks::{ContextHooks, ExportTimer, GateWait, GrantProbe, LeaseTiming, OwnerHooks};
use owner::Shared;
use queue::{Queue, is_maintenance_request, is_sealed_retirement, next_work};
use run::run;

pub(super) use context::ControlContext;
#[cfg(test)]
pub(super) use context::DEADLINE_CLOSE_KINDS;
pub(super) use owner::ControlOwner;
pub(super) use queue::{is_sealed_replay_page, is_stream_request};

#[cfg(test)]
mod tests;

const MAX_COMMANDS: usize = 64;
const MAX_COMMAND_BYTES: usize = 256 * 1024 * 1024;
// See `Shared::flush` for the capacity bound.
pub(super) const FLUSH_QUEUE: usize = 2 * MAX_COMMANDS + 16;

// Bound of one control's flush barrier. The barrier runs `flush_logs`, which
// syncs every log, so a loaded disk can take seconds. A fence adds the time to
// write back the bytes it reports (`fence_write_back`), as its deadline does.
// For a lifecycle-class control the limit stays below the deadline and the
// owner answers first; a data-path control's shorter budget can expire first
// (peer timeout, not a lost reply). A timeout fails only that control: no
// metadata was touched, nothing is poisoned, and the flusher may still
// complete the barrier.
const FLUSH_BARRIER_TIMEOUT: Duration = Duration::from_secs(20);

/// Result of one deferred archive teardown worker: on failure it returns the
/// NQNs that still need teardown so the next retirement retry can repeat it.
pub(super) type ArchiveRevokeResult = Result<(), (Vec<String>, TcpError)>;
pub(super) type ArchiveRevokerHandle = JoinHandle<ArchiveRevokeResult>;

/// The extent grant a request asks for, with what makes its repeat the same
/// grant.
pub(super) enum LiveGrant {
    Lease { request: [u8; 16] },
    Prelease { after: [u8; 16] },
}

pub(super) struct ControlWork {
    pub(super) id: u64,
    /// The accepted control connection that sent this request. Pins it creates
    /// are released when that session ends.
    pub(super) session: u64,
    pub(super) request: Request,
    pub(super) limits: TcpLimits,
    pub(super) queued: Option<Instant>,
    pub(super) charge: usize,
    pub(super) completed: mpsc::SyncSender<reactor::WorkCompletion>,
    /// Wakes the session once the reply is published. Drops after
    /// `complete`/`deliver` on every path of `run`, or moves into the parked
    /// hub waiter. `None` for a submission that has no session.
    pub(super) progress: Option<super::progress_wait::CompletionNotify>,
}

/// Admission answer for one control request.
// `Full` hands the caller's request back by value for a retry. Boxing it would
// allocate on the backpressure path, and the enum only lives on the stack
// between admission and the reply.
#[allow(clippy::large_enum_variant)]
pub(super) enum Submit {
    /// Queued for the control workers.
    Accepted,
    /// The queue is full; the session retries this same request later.
    Full(ControlWork),
    /// The owner stopped (a failed persistence or shutdown) and its workers
    /// have exited. The request can never run on this owner; it was dropped.
    Stopped,
}

/// Publish a command's reply to its session. The admission must already be retired.
pub(super) fn deliver(
    id: u64,
    completed: mpsc::SyncSender<reactor::WorkCompletion>,
    response: Result<Response, TcpError>,
) {
    // The session holds one slot per admitted request, so the send fails only
    // when the session is gone, and then no one waits for this reply.
    let _ = completed.try_send(reactor::WorkCompletion { id, response });
}
