//! The bounded command mailbox of one owner control actor, the wake-ups its
//! waiters use and the handle the callers hold.

use super::*;

pub(super) enum ControlCommand {
    Resolve {
        position: PhysicalValueAddress,
        deadline: Instant,
        reply: mpsc::SyncSender<ResolveReply>,
    },
    EvictRetirement {
        generation: u64,
        files: WalFileOffsets,
        reply: mpsc::SyncSender<EvictReply>,
    },
    RetireFailed {
        files: Vec<Arc<FileSlot>>,
        lost: bool,
        reply: mpsc::SyncSender<FailureReply>,
    },
    Quiesce {
        reply: mpsc::SyncSender<QuiesceReply>,
    },
    Shutdown {
        reply: mpsc::SyncSender<ShutdownReply>,
    },
    #[cfg_attr(not(test), allow(dead_code, reason = "only tests send it"))]
    Hook(HookCommand),
}

pub(super) struct MailboxState {
    pub(super) queue: VecDeque<ControlCommand>,
    actor: Option<Thread>,
    pub(super) closed: bool,
}

/// Bounded command mailbox for one owner control actor: at most `capacity`
/// commands are queued, and a sender to a full one waits for room.
/// Lock order: the actor peeks `state` while it holds its client lock; no
/// path takes a client lock while it holds `state`.
pub(super) struct Mailbox {
    pub(super) state: Mutex<MailboxState>,
    /// Signalled when the actor takes a command and when the mailbox closes.
    room: Condvar,
    capacity: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ControlSendError {
    Closed,
    TimedOut,
}

impl Mailbox {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(MailboxState {
                queue: VecDeque::with_capacity(capacity.min(64)),
                actor: None,
                closed: false,
            }),
            room: Condvar::new(),
            capacity,
        }
    }

    /// Whether the actor's next command is a resolve.
    pub(super) fn next_is_resolve(&self) -> bool {
        matches!(
            self.state.lock().queue.front(),
            Some(ControlCommand::Resolve { .. })
        )
    }

    pub(super) fn is_full(&self) -> bool {
        self.state.lock().queue.len() >= self.capacity
    }

    /// Queue `command`, waiting until `deadline` for room. A deadline already
    /// passed does not wait.
    pub(super) fn send(
        &self,
        command: ControlCommand,
        deadline: Instant,
    ) -> Result<(), ControlSendError> {
        let mut state = self.state.lock();
        self.room.wait_while_until(
            &mut state,
            |state| !state.closed && state.queue.len() >= self.capacity,
            deadline,
        );
        if state.closed {
            return Err(ControlSendError::Closed);
        }
        if state.queue.len() >= self.capacity {
            return Err(ControlSendError::TimedOut);
        }
        state.queue.push_back(command);
        if let Some(actor) = &state.actor {
            actor.unpark();
        }
        Ok(())
    }

    /// The actor's next command. Without one, parks until a send, a close or
    /// a retirement notice and returns `None`.
    pub(super) fn next_or_park(&self, retire_pending: &AtomicBool) -> Option<ControlCommand> {
        let mut state = self.state.lock();
        if let Some(command) = state.queue.pop_front() {
            drop(state);
            self.room.notify_one();
            return Some(command);
        }
        // An `unpark` between the unlock and the park makes the park return.
        if !state.closed && !retire_pending.load(Ordering::SeqCst) {
            drop(state);
            thread::park();
        }
        None
    }

    pub(super) fn is_closed(&self) -> bool {
        self.state.lock().closed
    }

    fn unpark(&self) {
        let state = self.state.lock();
        if let Some(actor) = &state.actor {
            actor.unpark();
        }
    }

    pub(super) fn register_actor(&self) {
        self.state.lock().actor = Some(thread::current());
    }

    pub(super) fn close(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        state.queue.clear();
        if let Some(actor) = &state.actor {
            actor.unpark();
        }
        drop(state);
        self.room.notify_all();
    }
}

/// A condition-variable notification of control progress on one owner.
/// Waiters never share a drainable eventfd, so one waiter cannot consume the
/// wake of another.
pub(super) struct WaitNotify {
    generation: Mutex<u64>,
    changed: Condvar,
}

impl WaitNotify {
    pub(super) fn new() -> Self {
        Self {
            generation: Mutex::new(0),
            changed: Condvar::new(),
        }
    }

    pub(super) fn generation(&self) -> u64 {
        *self.generation.lock()
    }

    pub(super) fn notify_all(&self) {
        let mut generation = self.generation.lock();
        *generation = generation.wrapping_add(1);
        drop(generation);
        self.changed.notify_all();
    }

    /// Waits until the generation leaves `observed`; `true` when `deadline`
    /// passed first.
    pub(super) fn wait_changed(&self, observed: u64, deadline: Instant) -> bool {
        let mut generation = self.generation.lock();
        *generation == observed
            && self
                .changed
                .wait_until(&mut generation, deadline)
                .timed_out()
    }
}

/// One owner's published grant table, control mailbox and wait state.
#[derive(Clone)]
pub(super) struct OwnerControl {
    pub(super) mailbox: Arc<Mailbox>,
    pub(super) snapshot: Arc<ArcSwap<GrantSnapshot>>,
    pub(super) session: Arc<AtomicU64>,
    pub(super) pins: Arc<OwnerPins>,
    pub(super) wait: Arc<WaitNotify>,
    pub(super) retire_pending: Arc<AtomicBool>,
}

impl OwnerControl {
    /// Publish a deferred-retirement notice. The sticky `unpark` token cannot
    /// be lost between the actor's check and its park; the flag is the source
    /// of truth and the actor clears it with `swap(false, SeqCst)`.
    pub(super) fn mark_retire_pending(&self) {
        // SeqCst: the actor clears and checks this flag in the same total
        // order as the file slot's retirement handshake.
        self.retire_pending.store(true, Ordering::SeqCst);
        self.mailbox.unpark();
    }

    pub(super) fn send(
        &self,
        command: ControlCommand,
        deadline: Instant,
    ) -> Result<(), ControlSendError> {
        self.mailbox.send(command, deadline)
    }
}
