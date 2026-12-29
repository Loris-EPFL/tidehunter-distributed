//! The FIFO of accepted control work: which request may run next beside the
//! ones already running.

use super::*;

pub(super) struct Queue {
    pub(super) work: VecDeque<ControlWork>,
    // Includes the command executing off-lock, not just waiting commands.
    pub(super) requests: usize,
    pub(super) bytes: usize,
    pub(super) stopped: bool,
    pub(super) flush_failed: bool,
    // Stream operations between dequeue and completion/flush hand-off.
    pub(super) active_appends: usize,
    // Live exports and file retirements in flight. They exclude each other;
    // both count in `active_appends`, so a fence or seal waits for them.
    pub(super) active_exports: usize,
    pub(super) active_retirements: usize,
    // The older-stream ones among `active_retirements`: each holds the
    // live-control gate in its handler.
    pub(super) active_sealed_retirements: usize,
    // Resolves and pin releases in flight. An older-stream retirement starts
    // only when there is none, so it cannot take the gate ahead of them.
    pub(super) active_gated: usize,
    // Requests set aside while such a retirement runs, in arrival order: each
    // would only park a worker on that gate, another such retirement included. They still count in `requests` and
    // go back to the front of `work` when the last one leaves.
    pub(super) gated: VecDeque<ControlWork>,
    // An exclusive control is executing; nothing else may start.
    pub(super) control_active: bool,
    /// Diagnostic: the request kind name of the exclusive control executing
    /// now. Set when a `WorkClass::Control` is dequeued and cleared when its
    /// slot leaves, paired with `control_active`.
    pub(super) active_control: Option<&'static str>,
    /// Diagnostic: what gated the FIFO at the last park — the executing
    /// exclusive control, or the front request every later request waits
    /// behind. Taken by the next dequeue, so a slow request can name its
    /// head-of-line blocker.
    pub(super) last_blocker: Option<&'static str>,
}

/// Holds the scheduling state of one running command and releases it on drop
/// (also on unwind).
///
/// No wake is lost: workers check the queue under its lock and park only when
/// the front cannot run. Each change that can make a front runnable leaves one
/// worker that will check it: `try_submit` and a dequeue wake one when the
/// front can run ([`Queue::wake_for_front`]), and the worker that drops a
/// `Slot` checks the queue next itself. Only a worker that
/// cannot check (unwinding) or a stopped owner, whose parked workers must see
/// the queue drain and exit, wakes every worker.
pub(super) struct Slot<'a> {
    pub(super) shared: &'a Shared,
    pub(super) class: WorkClass,
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        let mut queue = self.shared.queue.lock();
        self.class.leave(&mut queue);
        if queue.stopped || std::thread::panicking() {
            self.shared.ready.notify_all();
        }
    }
}

/// Requests that move data through one log's WAL. They overlap each other; the
/// log's own state lock orders them. Everything else is an exclusive control.
// Seal/fence are exclusive barriers: they wait for active stream operations,
// including an unlocked close scan. Direct storage callers use `sealing`.
// A durable-progress poll overlaps writes: it takes no append ticket and no
// flush barrier, and leaves its slot before it parks.
// A live pin release removes one inventory entry under the live-control gate
// and moves no bytes. As an exclusive control it waited for every active
// stream operation, so a read lane's release at the queue front blocked every
// later progress, adoption and resolve request while a parked stream request
// held the append ticket (observed: a `DurableProgress` poll queued 65 s). It
// has no ordering dependency on those operations, so it overlaps them; the
// live-control gate still orders it against fence, seal and retirement.
pub(in crate::distributed::tcp) fn is_stream_request(request: &Request) -> bool {
    matches!(
        request,
        Request::DurableProgress { .. }
            | Request::WaitLiveArchiveRetirementStatus { .. }
            | Request::LeaseLiveExtent { .. }
            | Request::PreleaseLiveExtent { .. }
            | Request::AdoptLiveExtent { .. }
            | Request::ResolveLiveRecords { .. }
            | Request::ReleaseLiveEpochPin { .. }
    )
}

/// Live export creation. It overlaps stream work, so a read never waits for a
/// close scan, but it is mutually exclusive with file maintenance: a serving
/// retirement revokes a victim's binding before its retirement root is
/// durable, and an export in that window would republish a tombstoned file.
pub(in crate::distributed::tcp) fn is_export_request(request: &Request) -> bool {
    matches!(request, Request::OpenLiveExports { .. })
}

/// File retirement and read-only file inventory. They overlap stream requests
/// and never take control's exclusive slot, so grants of published files,
/// adoptions and durable-progress polls keep running while a retirement revokes
/// namespaces and unlinks files. Fence, seal and shutdown still wait for them
/// as active stream work.
///
/// The retirement of an older sealed stream's files also holds the live-control
/// and lifecycle gates in its handler. Live read publication, pin release and
/// another older-stream retirement are set aside until it ends; a grant that
/// must first publish its file waits for it in its worker.
pub(in crate::distributed::tcp) fn is_maintenance_request(request: &Request) -> bool {
    is_retirement_request(request)
        || matches!(
            request,
            Request::FileInventoryPage { .. }
                | Request::RelocationPage { .. }
                | Request::RetirementFiles { .. }
        )
}

/// Maintenance that revokes and unlinks WAL files, of the serving stream or of
/// an older sealed one. Only this maintenance excludes live export creation and
/// sealed replay pages; the read-only inventory, relocation and retirement file
/// pages overlap them like any stream work.
fn is_retirement_request(request: &Request) -> bool {
    matches!(request, Request::RetireWalFiles { .. })
}

/// Retirement of an older sealed stream's files. It takes the owner-wide flush
/// barrier, which the serving stream's retirement does not.
pub(super) fn is_sealed_retirement(request: &Request) -> bool {
    matches!(
        request,
        Request::RetireWalFiles {
            authority_epoch,
            epoch,
            ..
        } if epoch != authority_epoch
    )
}

/// Stream requests whose handler takes the live-control gate.
fn is_gated_stream_request(request: &Request) -> bool {
    matches!(
        request,
        Request::ResolveLiveRecords { .. } | Request::ReleaseLiveEpochPin { .. }
    )
}

/// Requests that may start beside a retirement and whose handler takes the
/// live-control gate. A second older-stream retirement is one: admitted, it
/// would park a worker and overtake the requests set aside before it.
fn takes_live_control_gate(request: &Request) -> bool {
    is_gated_stream_request(request) || is_sealed_retirement(request)
}

/// How a dequeued command holds the owner.
#[derive(Clone, Copy)]
pub(super) enum WorkClass {
    /// Appends, grants and adoptions.
    Stream,
    /// Record resolution and pin release: stream work under the live-control
    /// gate.
    GatedStream,
    /// Read-only file inventory and relocation pages.
    Maintenance,
    /// File retirement: maintenance that revokes and unlinks files.
    Retirement,
    /// The same for an older sealed stream, under the live-control gate.
    SealedRetirement,
    /// Live export creation.
    Export,
    /// Everything else: an exclusive barrier for the whole owner.
    Control,
}

impl WorkClass {
    /// Count a dequeued command. Lock: the queue lock, held by the caller.
    /// Exports and retirements also count in `active_appends`, so a fence or
    /// seal waits for them; `enter` and `leave` must stay paired.
    fn enter(self, queue: &mut Queue) {
        match self {
            Self::Stream | Self::Maintenance => queue.active_appends += 1,
            Self::GatedStream => {
                queue.active_appends += 1;
                queue.active_gated += 1;
            }
            Self::Retirement => {
                queue.active_appends += 1;
                queue.active_retirements += 1;
            }
            Self::SealedRetirement => {
                queue.active_appends += 1;
                queue.active_retirements += 1;
                queue.active_sealed_retirements += 1;
            }
            Self::Export => {
                queue.active_appends += 1;
                queue.active_exports += 1;
            }
            Self::Control => queue.control_active = true,
        }
        debug_assert!(queue.active_exports + queue.active_retirements <= queue.active_appends);
    }

    /// Undo `enter` when the command completes or unwinds.
    fn leave(self, queue: &mut Queue) {
        match self {
            Self::Stream | Self::Maintenance => queue.active_appends -= 1,
            Self::GatedStream => {
                queue.active_appends -= 1;
                queue.active_gated -= 1;
            }
            Self::Retirement => {
                queue.active_appends -= 1;
                queue.active_retirements -= 1;
            }
            Self::SealedRetirement => {
                queue.active_appends -= 1;
                queue.active_retirements -= 1;
                queue.active_sealed_retirements -= 1;
                if queue.active_sealed_retirements == 0 {
                    // Back to the front in arrival order. The worker that
                    // leaves dequeues next and wakes the others.
                    while let Some(work) = queue.gated.pop_back() {
                        queue.work.push_front(work);
                    }
                }
            }
            Self::Export => {
                queue.active_appends -= 1;
                queue.active_exports -= 1;
            }
            Self::Control => {
                queue.control_active = false;
                queue.active_control = None;
            }
        }
        debug_assert!(queue.active_exports + queue.active_retirements <= queue.active_appends);
    }
}

/// A read-only page of a sealed owner epoch. Its handler accepts only a
/// `Sealed` (or abandoned) source generation, so the bytes it reads are
/// immutable and stream work on the active epoch cannot change them. The live
/// control gate still orders it against fence, seal and generation trim. It
/// therefore does not wait for active stream work before it starts, except for
/// a file retirement, which may unlink files of its source epoch.
pub(in crate::distributed::tcp) fn is_sealed_replay_page(request: &Request) -> bool {
    matches!(request, Request::ReplayLiveWal { .. })
}

impl Queue {
    /// How the front request would run now, or `None` if it must wait or the
    /// queue is empty. Stream requests overlap; the log orders their state
    /// changes. Exports overlap stream work and read-only file pages, but not a
    /// file retirement, and a retirement waits for an export in flight, an
    /// older stream's also for resolves and pin releases in flight. A
    /// sealed replay page starts beside stream work but waits for a retirement.
    /// Other exclusive controls wait for all earlier stream, maintenance and
    /// export operations, including stream requests, and block later work until
    /// completion.
    pub(super) fn runnable(&self) -> Option<WorkClass> {
        match self.work.front() {
            None => None,
            Some(_) if self.control_active => None,
            Some(front) if is_gated_stream_request(&front.request) => Some(WorkClass::GatedStream),
            Some(front) if is_stream_request(&front.request) => Some(WorkClass::Stream),
            Some(front) if is_maintenance_request(&front.request) => {
                if is_retirement_request(&front.request) {
                    let (class, gate_free) = if is_sealed_retirement(&front.request) {
                        (WorkClass::SealedRetirement, self.active_gated == 0)
                    } else {
                        (WorkClass::Retirement, true)
                    };
                    (self.active_exports == 0 && gate_free).then_some(class)
                } else {
                    Some(WorkClass::Maintenance)
                }
            }
            Some(front) if is_export_request(&front.request) => {
                (self.active_retirements == 0).then_some(WorkClass::Export)
            }
            Some(front) if is_sealed_replay_page(&front.request) => {
                (self.active_retirements == 0).then_some(WorkClass::Control)
            }
            Some(_) => (self.active_appends == 0).then_some(WorkClass::Control),
        }
    }

    /// Wake one worker if the front can run. Otherwise remember what gates the
    /// FIFO, so that a slow request can name its head-of-line blocker.
    pub(super) fn wake_for_front(&mut self, ready: &Condvar) {
        // An exclusive control queued behind a set-aside request cannot start
        // before it returns: the retirement holds an append ticket.
        while self.active_sealed_retirements > 0
            && self
                .work
                .front()
                .is_some_and(|work| takes_live_control_gate(&work.request))
        {
            if let Some(work) = self.work.pop_front() {
                self.gated.push_back(work);
            }
        }
        if self.runnable().is_some() {
            ready.notify_one();
        } else if let Some(front) = self.work.front() {
            self.last_blocker = Some(
                self.active_control
                    .unwrap_or_else(|| request_kind_name(&front.request)),
            );
        }
    }
}

/// Dequeue the front request once it can run (see [`Queue::runnable`]).
/// Returns `None` once stopped and empty.
pub(super) fn next_work(shared: &Shared) -> Option<(ControlWork, Slot<'_>, ControlDiag)> {
    let mut queue = shared.queue.lock();
    loop {
        if queue.stopped && queue.work.is_empty() {
            return None;
        }
        let Some(class) = queue.runnable() else {
            // Diagnostic: name what gates the FIFO — the executing exclusive
            // control, or the front request every later request waits behind —
            // so a slow request can report its head-of-line blocker.
            let blocker = queue.active_control.or_else(|| {
                queue
                    .work
                    .front()
                    .map(|front| request_kind_name(&front.request))
            });
            if let Some(blocker) = blocker {
                queue.last_blocker = Some(blocker);
            }
            shared.ready.wait(&mut queue);
            continue;
        };
        // Diagnostic capture under the same lock: the FIFO depth, inclusive,
        // at dequeue, and the gate last recorded before this dequeue. A
        // drained FIFO clears the record, so the next gate starts fresh.
        let depth = queue.work.len();
        let blocker = queue.last_blocker;
        let work = queue.work.pop_front()?;
        if queue.work.is_empty() {
            queue.last_blocker = None;
        }
        if matches!(class, WorkClass::Control) {
            queue.active_control = Some(request_kind_name(&work.request));
        }
        // Relaxed: evidence only, never publication of owner state.
        if let Some(queued) = work.queued {
            let wait_ns = queued.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            shared
                .context
                .control_queue_wait_max_ns
                .fetch_max(wait_ns, Ordering::Relaxed);
        }
        let diag = ControlDiag::capture(&work, depth, blocker);
        class.enter(&mut queue);
        queue.wake_for_front(&shared.ready);
        return Some((work, Slot { shared, class }, diag));
    }
}
