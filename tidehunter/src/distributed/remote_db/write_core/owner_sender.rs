use super::super::{Command, LocalDbError};
use super::owner_queue::OwnerQueue;
use parking_lot::{Condvar, Mutex};
use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak, mpsc};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};
use tidehunter_sync_core::wake::check_park_check;

pub(in crate::distributed::remote_db) struct OrderedCommand {
    pub before_owner_seq: u64,
    pub command: Command,
}

#[derive(Default)]
struct CapacityState {
    generation: u64,
    closed: bool,
}

#[derive(Default)]
struct Capacity {
    state: Mutex<CapacityState>,
    changed: Condvar,
    /// Set once the channel is closed or its receiver is gone, for the READY
    /// wake, which sends nothing and takes no lock.
    stopped: AtomicBool,
    /// Controls sent and not yet received, never fewer: the worker polls the
    /// channel, under owner.order, only while it is not zero.
    pending: AtomicUsize,
    #[cfg(test)]
    full_park: Mutex<Option<mpsc::SyncSender<()>>>,
}

/// One owner's worker receives this bounded control channel. Full controls wait
/// without holding owner.order, up to the configured deadline. Dropping the
/// receiver wakes all senders as stopped.
/// A successful send under owner.order is the control's linearization point.
/// The capacity mutex is never held with owner.order or any write-core lock.
/// Send lock order: owner.order → sender mutex, never the reverse. Neither is
/// held while waiting for capacity or joining. A READY entry takes neither: the
/// owner queue holds it, and its wake is `unpark_worker` and the eventfd.
pub(in crate::distributed::remote_db) struct OwnerSender {
    sender: Mutex<Option<mpsc::SyncSender<OrderedCommand>>>,
    queue: Arc<OwnerQueue>,
    capacity: Arc<Capacity>,
    timeout: Duration,
    worker: OnceLock<Thread>,
    wake: OnceLock<Weak<OwnedFd>>,
    #[cfg(test)]
    waiting: Mutex<Option<mpsc::SyncSender<()>>>,
}

pub(in crate::distributed::remote_db) struct OwnerReceiver {
    receiver: mpsc::Receiver<OrderedCommand>,
    capacity: Arc<Capacity>,
}

impl OwnerSender {
    pub fn channel(
        capacity: usize,
        queue: Arc<OwnerQueue>,
        timeout: Duration,
    ) -> (Self, OwnerReceiver) {
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let capacity = Arc::new(Capacity::default());
        (
            Self {
                sender: Mutex::new(Some(sender)),
                queue,
                capacity: Arc::clone(&capacity),
                timeout,
                worker: OnceLock::new(),
                wake: OnceLock::new(),
                #[cfg(test)]
                waiting: Mutex::new(None),
            },
            OwnerReceiver { receiver, capacity },
        )
    }

    pub fn set_worker(&self, worker: Thread) {
        let _ = self.worker.set(worker);
    }

    /// True when the worker takes no more work.
    pub fn stopped(&self) -> bool {
        self.capacity.stopped.load(Ordering::Acquire)
    }

    /// Wakes the worker's park, without a lock. A wake before the park is kept
    /// as the thread's token, so it is not lost.
    pub fn unpark_worker(&self) {
        if let Some(worker) = self.worker.get() {
            worker.unpark();
        }
    }

    /// The owner worker's eventfd, signaled when this sender closes so a
    /// worker parked in a readiness wait wakes without a timer.
    pub fn set_worker_wake(&self, wake: Arc<OwnedFd>) {
        let _ = self.wake.set(Arc::downgrade(&wake));
    }

    pub fn close(&self) {
        let sender = self.sender.lock().take();
        drop(sender);
        self.capacity.stopped.store(true, Ordering::Release);
        {
            let mut state = self.capacity.state.lock();
            state.closed = true;
            self.capacity.changed.notify_all();
        }
        self.unpark_worker();
        if let Some(wake) = self.wake.get().and_then(Weak::upgrade) {
            let _ = super::super::signal_worker_wake(&wake);
        }
    }

    #[cfg(test)]
    pub fn observe_full_park(&self, entered: mpsc::SyncSender<()>) {
        *self.capacity.full_park.lock() = Some(entered);
    }

    pub fn try_send(&self, command: Command) -> Result<(), mpsc::TrySendError<Command>> {
        let result = self.queue.capture_order(|before_owner_seq| {
            let sender = self.sender.lock();
            let Some(sender) = sender.as_ref() else {
                return Err(mpsc::TrySendError::Disconnected(command));
            };
            // Counted before the send and under owner.order, so an allocation
            // after this control publishes the count with its own bound (see
            // `OwnerReceiver::poll`). Relaxed: the lock orders it.
            self.capacity.pending.fetch_add(1, Ordering::Relaxed);
            sender
                .try_send(OrderedCommand {
                    before_owner_seq,
                    command,
                })
                .map_err(|error| {
                    self.capacity.pending.fetch_sub(1, Ordering::Relaxed);
                    match error {
                        mpsc::TrySendError::Full(ordered) => {
                            mpsc::TrySendError::Full(ordered.command)
                        }
                        mpsc::TrySendError::Disconnected(ordered) => {
                            mpsc::TrySendError::Disconnected(ordered.command)
                        }
                    }
                })
        });
        // The worker parks between channel checks (`park_recv`), so every
        // send unparks it, a refused one too.
        self.unpark_worker();
        result
    }

    pub fn send(&self, command: Command) -> Result<(), LocalDbError> {
        self.send_until(command, Instant::now() + self.timeout)
    }

    pub fn send_until(&self, mut command: Command, deadline: Instant) -> Result<(), LocalDbError> {
        // This is a deadline-bounded capacity wait, not an operation retry:
        // failed try_send has no effect and releases owner.order before waiting.
        loop {
            let generation = self.capacity.state.lock().generation;
            if Instant::now() >= deadline {
                return Err(LocalDbError::new(
                    "owner control deadline expired before admission",
                ));
            }
            match self.try_send(command) {
                Ok(()) => return Ok(()),
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    return Err(LocalDbError::new("TCP worker stopped"));
                }
                Err(mpsc::TrySendError::Full(returned)) => command = returned,
            }
            #[cfg(test)]
            if let Some(waiting) = self.waiting.lock().take() {
                let _ = waiting.try_send(());
            }
            let mut state = self.capacity.state.lock();
            if state.closed {
                return Err(LocalDbError::new("TCP worker stopped"));
            }
            // A receive between the failed send and this lock must not strand
            // the waiter. The receiver increments under this same mutex.
            if state.generation == generation {
                self.capacity.changed.wait_until(&mut state, deadline);
            }
        }
    }
}

impl Drop for OwnerSender {
    fn drop(&mut self) {
        self.close();
    }
}

impl OwnerReceiver {
    /// The caller has completed the SeqCst owner-queue parking handshake.
    /// Local metadata is full, so stop receiving: the bounded channel fills and
    /// control senders back off on Capacity.changed. READY unparks this thread.
    /// Only for a worker with no adoption or flight progress pending.
    pub fn park_full(&self) {
        self.note_full_park();
        thread::park();
    }

    /// Reports a wait with full local metadata to a test.
    pub fn note_full_park(&self) {
        #[cfg(test)]
        if let Some(entered) = self.capacity.full_park.lock().take() {
            let _ = entered.try_send(());
        }
    }

    /// Accounts for one received control.
    fn notify_capacity(&self) {
        self.capacity.pending.fetch_sub(1, Ordering::Relaxed);
        let mut state = self.capacity.state.lock();
        state.generation = state.generation.wrapping_add(1);
        self.capacity.changed.notify_all();
    }

    /// Capture controls and the allocation bound in one owner-order section.
    /// Notify capacity only after releasing owner.order. With no control
    /// pending it takes no lock: the bound alone is read.
    pub fn poll(
        &self,
        queue: &OwnerQueue,
        budget: usize,
        mut accept: impl FnMut(OrderedCommand),
    ) -> (u64, bool) {
        // The bound first (Acquire): a control sent before an allocation
        // below it was counted before that allocation released the bound, so
        // the count read after it includes the control. A control that the
        // count misses has a fence at or above the bound.
        let below = queue.allocated_below();
        if self.capacity.pending.load(Ordering::Relaxed) == 0
            && !self.capacity.stopped.load(Ordering::Acquire)
        {
            // A full local queue takes nothing more, as the empty loop below.
            return (if budget == 0 { queue.head() } else { below }, false);
        }
        let mut received = 0;
        let mut disconnected = false;
        let bound = queue.capture_order(|next| {
            let mut bound = queue.head();
            for _ in 0..budget {
                match self.receiver.try_recv() {
                    Ok(command) => {
                        received += 1;
                        bound = command.before_owner_seq;
                        accept(command);
                    }
                    Err(mpsc::TryRecvError::Empty) => return next,
                    Err(mpsc::TryRecvError::Disconnected) => {
                        disconnected = true;
                        return next;
                    }
                }
            }
            bound
        });
        for _ in 0..received {
            self.notify_capacity();
        }
        (bound, disconnected)
    }

    /// Takes at most one queued control without waiting.
    pub fn try_recv(&self) -> Result<OrderedCommand, mpsc::TryRecvError> {
        let result = self.receiver.try_recv();
        if result.is_ok() {
            self.notify_capacity();
        }
        result
    }

    /// Waits for a control, a READY entry or close, then takes at most one
    /// control; `Empty` after a READY wake. The caller has done the owner-queue
    /// parking handshake. Every producer unparks this thread after its send or
    /// entry. The channel is checked right before the park, so a control whose
    /// token an earlier park consumed cannot be stranded.
    pub fn park_recv(&self) -> Result<OrderedCommand, mpsc::TryRecvError> {
        check_park_check(
            || match self.try_recv() {
                Err(mpsc::TryRecvError::Empty) => None,
                other => Some(other),
            },
            thread::park,
        )
        .unwrap_or(Err(mpsc::TryRecvError::Empty))
    }

    #[cfg(test)]
    pub fn recv(&self) -> Result<OrderedCommand, mpsc::RecvError> {
        let result = self.receiver.recv();
        if result.is_ok() {
            self.notify_capacity();
        }
        result
    }
}

impl Drop for OwnerReceiver {
    fn drop(&mut self) {
        self.capacity.stopped.store(true, Ordering::Release);
        // Under the guard `wait_until` checks `closed` under: a parking_lot
        // notify outside it can fall between the check and the park and be
        // dropped, which costs the sender one full wait before it sees the
        // close.
        let mut state = self.capacity.state.lock();
        state.closed = true;
        self.capacity.changed.notify_all();
    }
}

#[cfg(test)]
mod tests;
