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

/// Bounded command mailbox for one owner control actor. Senders never
/// allocate queue nodes; a full mailbox waits on its deadline and retries.
/// Lock order: the actor peeks `state` while it holds its client lock; no
/// path takes a client lock while it holds `state`.
pub(super) struct Mailbox {
    pub(super) state: Mutex<MailboxState>,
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

    fn send(&self, command: ControlCommand, deadline: Instant) -> Result<(), ControlSendError> {
        loop {
            let mut state = self.state.lock();
            if state.closed {
                return Err(ControlSendError::Closed);
            }
            if state.queue.len() < self.capacity {
                state.queue.push_back(command);
                if let Some(actor) = &state.actor {
                    actor.unpark();
                }
                return Ok(());
            }
            drop(state);
            if Instant::now() >= deadline {
                return Err(ControlSendError::TimedOut);
            }
            // Cold path: the mailbox holds more than `max_pending_reads`
            // control commands. Sleep briefly so the actor drains one first.
            thread::sleep(Duration::from_micros(50));
        }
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
