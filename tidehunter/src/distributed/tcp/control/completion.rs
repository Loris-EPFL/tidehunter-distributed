//! Completion of one admitted control: retire its admission, then publish its
//! reply. The reply is the last effect of an admitted command.

use super::*;

/// What completing one dequeued command needs.
pub(super) struct Ticket {
    pub(super) id: u64,
    /// Byte credits of the command's admission.
    pub(super) charge: usize,
    pub(super) completed: mpsc::SyncSender<reactor::WorkCompletion>,
    /// Stamped at dequeue, for the handling time of the diagnostic.
    pub(super) began: Instant,
    pub(super) diag: ControlDiag,
}

impl Ticket {
    pub(super) fn complete(self, shared: &Shared, response: Result<Response, TcpError>) {
        // Retire the admission before publishing the reply. The reply is the
        // last effect of an admitted command, so a thread that holds it (or is
        // ordered after its receiver, e.g. by a session join) must see the
        // owner quiescent: `finish_live_target_shutdown` refuses teardown
        // while `requests != 0`, and a session retrying a full `try_submit`
        // after this reply must find the slot free. The queue mutex release is
        // sequenced before `try_send`, and the channel orders it before the
        // receiver's next queue lock. Crash consistency is unchanged: every
        // durable effect of the command (the WAL write, and the covering sync
        // for Synchronous) precedes this call; only delivery of the already
        // computed reply follows the release. Releasing first admits at most
        // one extra in-transit completion per worker and the flusher beyond
        // `MAX_COMMANDS`, so admission stays bounded. Parked durable-progress
        // polls add at most the progress hub's waiter bound.
        release(shared, self.charge);
        // Reported once, after the admission is retired and before the reply:
        // the line names the queue wait, the handling time and the
        // head-of-line blocker of a request that was slow or was a
        // write-resume probe.
        self.diag.report(shared, self.began.elapsed());
        super::deliver(self.id, self.completed, response);
    }
}

/// Retire one admitted command's request and byte credits.
pub(super) fn release(shared: &Shared, charge: usize) {
    let mut queue = shared.queue.lock();
    queue.requests -= 1;
    queue.bytes -= charge;
}
