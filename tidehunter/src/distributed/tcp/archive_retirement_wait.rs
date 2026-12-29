//! Owner-side revision wait for archive retirement status.
//!
//! A coordinator that must not spin-poll sends `WaitLiveArchiveRetirementStatus`
//! with the last status revision it saw and a deadline. The control worker
//! answers at once when the revision already moved past that value; otherwise
//! it parks the request in this hub. The hub answers when a retirement handler
//! notifies a status change or at the deadline, without holding a control FIFO
//! slot.

use super::inventory::NodeInventory;
use super::live_wire::LiveArchiveRetirementStatusReply;
use super::*;
use std::sync::mpsc;

/// Longest wait an owner grants one status wait; a longer request is capped.
pub const ARCHIVE_RETIREMENT_WAIT_MAX: Duration = Duration::from_secs(5);
/// Parked status waits per node. A wait beyond this bound is answered at once
/// with the current status.
const MAX_WAITERS: usize = 16;
/// Hub command capacity.
const HUB_COMMANDS: usize = 64;

pub(super) fn capped_wait(max_wait_ms: u32) -> Duration {
    Duration::from_millis(u64::from(max_wait_ms)).min(ARCHIVE_RETIREMENT_WAIT_MAX)
}

/// The status one wait asks for and the revision it has already seen.
#[derive(Clone, Copy)]
pub(super) struct StatusWait {
    pub(super) epoch: u64,
    pub(super) include_carryover: bool,
    pub(super) after_status_revision: Option<u64>,
    pub(super) after_retired: Option<(u64, u64)>,
    pub(super) limit: u16,
    pub(super) wait_after_revision: u64,
    pub(super) frame_limit: usize,
}

impl StatusWait {
    pub(super) fn read(
        &self,
        inventory: &NodeInventory,
    ) -> Result<LiveArchiveRetirementStatusReply, TcpError> {
        inventory.live_archive_retirement_status(
            self.epoch,
            self.include_carryover,
            self.after_status_revision,
            self.after_retired,
            self.limit,
            self.frame_limit,
        )
    }

    /// Whether `reply` is news to the caller.
    pub(super) fn moved(&self, reply: &LiveArchiveRetirementStatusReply) -> bool {
        reply.status_revision > self.wait_after_revision
    }
}

/// A parked status wait, owned by the hub until it is answered.
pub(super) struct Waiter {
    pub(super) id: u64,
    pub(super) completed: mpsc::SyncSender<reactor::WorkCompletion>,
    pub(super) context: Arc<control::ControlContext>,
    pub(super) query: StatusWait,
    pub(super) deadline: Instant,
    pub(super) progress: Option<super::progress_wait::CompletionNotify>,
}

impl Waiter {
    fn outcome(&self, now: Instant) -> Option<Result<Response, TcpError>> {
        let reply = match self.query.read(&self.context.inventory.lock()) {
            Ok(reply) => reply,
            Err(error) => return Some(Err(error)),
        };
        (self.query.moved(&reply) || now >= self.deadline)
            .then_some(Ok(Response::LiveArchiveRetirementStatus(reply)))
    }

    fn answer(self, response: Result<Response, TcpError>) {
        let progress = self.progress;
        control::deliver(self.id, self.completed, response);
        drop(progress);
    }

    fn answer_refused(self, error: TcpError) {
        self.answer(Err(error));
    }
}

enum Command {
    Wait(Box<Waiter>),
    Changed,
    Stop,
}

/// Sender side of the archive retirement wait hub, held by the control owner.
#[derive(Clone)]
pub(super) struct HubSender(mpsc::SyncSender<Command>);

impl HubSender {
    /// Call after a request that may change the retirement status revision.
    /// A full queue drops the message: the hub re-checks every waiter after
    /// each queued command, and a queued command is handled after this change.
    pub(super) fn changed(&self) {
        let _ = self.0.try_send(Command::Changed);
    }

    /// Park `waiter`. A full hub queue refuses it with a typed `WouldBlock`;
    /// a stopped hub refuses it with `owner_stopped`.
    pub(super) fn park(&self, waiter: Box<Waiter>) {
        match self.0.try_send(Command::Wait(waiter)) {
            Ok(()) => {}
            Err(mpsc::TrySendError::Full(Command::Wait(waiter))) => {
                waiter.answer_refused(TcpError::with_kind(
                    io::ErrorKind::WouldBlock,
                    "archive retirement status waiters are full",
                ))
            }
            Err(mpsc::TrySendError::Disconnected(Command::Wait(waiter))) => waiter.answer_refused(
                TcpError::owner_stopped("archive retirement status wait hub stopped"),
            ),
            Err(_) => {}
        }
    }
}

/// The archive retirement wait hub thread. Dropping it answers every parked
/// wait and joins the thread.
pub(super) struct Hub {
    sender: HubSender,
    thread: Option<thread::JoinHandle<()>>,
}

impl Hub {
    pub(super) fn start() -> io::Result<Self> {
        let (sender, receiver) = mpsc::sync_channel(HUB_COMMANDS);
        let thread = thread::Builder::new()
            .name("archive-retirement-wait".into())
            .spawn(move || run(&receiver))?;
        Ok(Self {
            sender: HubSender(sender),
            thread: Some(thread),
        })
    }

    pub(super) fn sender(&self) -> HubSender {
        self.sender.clone()
    }
}

impl Drop for Hub {
    fn drop(&mut self) {
        let _ = self.sender.0.send(Command::Stop);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn run(receiver: &mpsc::Receiver<Command>) {
    let mut waiters: Vec<Waiter> = Vec::with_capacity(MAX_WAITERS);
    // Intended receive loop: it ends on `Stop` or when every sender is gone.
    loop {
        let next = match waiters.iter().map(|waiter| waiter.deadline).min() {
            None => receiver.recv().ok(),
            Some(deadline) => {
                match receiver.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                    Ok(command) => Some(command),
                    // A deadline passed: re-check as after a status change.
                    Err(mpsc::RecvTimeoutError::Timeout) => Some(Command::Changed),
                    Err(mpsc::RecvTimeoutError::Disconnected) => None,
                }
            }
        };
        match next {
            Some(Command::Wait(waiter)) if waiters.len() < MAX_WAITERS => {
                waiters.push(*waiter);
            }
            Some(Command::Wait(waiter)) => waiter.answer_refused(TcpError::with_kind(
                io::ErrorKind::WouldBlock,
                "archive retirement status waiters are full",
            )),
            Some(Command::Changed) => {}
            Some(Command::Stop) | None => {
                fail_all_stopped(
                    &mut waiters,
                    "owner stopped archive retirement status waits",
                );
                return;
            }
        }
        // At most MAX_WAITERS iterations. A new waiter is checked here too, so
        // a status change published between the worker's check and the park is
        // not missed.
        let now = Instant::now();
        let mut index = 0;
        while index < waiters.len() {
            match waiters[index].outcome(now) {
                Some(response) => waiters.swap_remove(index).answer(response),
                None => index += 1,
            }
        }
    }
}

/// The owner stopped (shutdown or a failed persistence): every parked wait is
/// terminal for this owner incarnation, not a retryable fence/seal.
fn fail_all_stopped(waiters: &mut Vec<Waiter>, reason: &str) {
    for waiter in waiters.drain(..) {
        waiter.answer(Err(TcpError::owner_stopped(reason)));
    }
}
