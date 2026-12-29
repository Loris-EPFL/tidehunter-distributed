//! The owner's handle: channel setup, spawn, control requests, stop and join.

use super::super::super::RemoteDatabaseConfig;
use super::super::core::{PublisherState, WriteCore};
use super::super::floor::PublishedFloor;
use super::super::range::RangeGate;
use super::actor::PublisherActor;
use super::{
    CONTROL_CAPACITY, ColdWaiterGuard, ColdWaiters, ControlMsg, FencingSnapshot, LocalDbError,
    PARK_STATE_LINGERING, PendingActor, PublisherHandle, PublisherShared, Running,
};
use crate::distributed::nvmeof::live_metrics::LiveNvmeCounters;
use crate::distributed::sharded_counter::ShardedCounter;
use arc_swap::ArcSwap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};
use tidehunter_sync_core::CacheLine;

impl PublisherHandle {
    /// Creates the channels and the shared floor, and moves the recovered
    /// state to the pending actor; the thread starts in [`Self::spawn`],
    /// which needs the finished `Arc<WriteCore>` for its weak reference.
    pub(in crate::distributed::remote_db) fn new(
        config: &RemoteDatabaseConfig,
        counters: Option<Arc<LiveNvmeCounters>>,
        floor: Arc<PublishedFloor>,
        range: Arc<RangeGate>,
        state: PublisherState,
    ) -> Self {
        let timeout = config.timeout;
        // The tracker wakes on backlog, not per frame: a quarter of
        // `max_pending_batches` published generations uncrossed, at least one.
        let wake_k = (config.max_pending_batches / 4).max(1);
        let (control, inbox) = mpsc::sync_channel(CONTROL_CAPACITY);
        // The cold fencing snapshot starts from the recovered state; the
        // tracker swaps it on fence/trim changes.
        let epochs = ArcSwap::from(Arc::new(FencingSnapshot {
            retained_epochs: state.retained_epochs.clone(),
            positions: state.positions.clone(),
        }));
        let shared = Arc::new(PublisherShared {
            floor,
            range,
            epochs,
            counters,
            shut: AtomicBool::new(false),
            fail_requested: AtomicBool::new(false),
            exited: AtomicBool::new(false),
            harvesters_in_flight: ShardedCounter::new(),
            handoff_in_flight: CacheLine(AtomicUsize::new(0)),
            crossed: CacheLine(AtomicU64::new(0)),
            cursor_wake_k: wake_k,
            park_state: CacheLine(AtomicUsize::new(PARK_STATE_LINGERING)),
            linger: Duration::from_micros(config.tracker_linger_us),
            published_seq: CacheLine(AtomicU64::new(0)),
            cold_waiters: ColdWaiters::default(),
            control_wake: control.clone(),
        });
        let pending = PendingActor { inbox, state };
        Self {
            control,
            shared,
            timeout,
            stopped: AtomicBool::new(false),
            running: std::sync::Mutex::new(None),
            pending_actor: std::sync::Mutex::new(Some(pending)),
        }
    }

    /// Moves the recovered state into a dedicated thread. Runs once, before
    /// open returns; a spawn failure fails the open instead of leaving writes
    /// without a publisher.
    pub(in crate::distributed::remote_db) fn spawn(
        &self,
        core: &Arc<WriteCore>,
    ) -> Result<(), LocalDbError> {
        let Some(pending) = self
            .pending_actor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        else {
            return Err(LocalDbError::new("publication actor already started"));
        };
        let actor = PublisherActor {
            core: Arc::downgrade(core),
            shared: Arc::clone(&self.shared),
        };
        let join = thread::Builder::new()
            .name("value-wal-publisher".to_owned())
            .spawn(move || actor.run(pending.inbox, pending.state))
            .map_err(LocalDbError::component)?;
        *self
            .running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Running { join });
        Ok(())
    }

    /// Enqueues a control request, waiting at most the configured timeout for
    /// room. `std::sync::mpsc` has no timed blocking send, so the wait is a
    /// bounded retry; it only runs when the actor is behind a burst, and the
    /// actor drains the whole inbox every turn, so the retry cadence is a
    /// lost-wake bound rather than an expected delay.
    fn send_control(&self, mut message: ControlMsg) -> Result<(), ControlMsg> {
        let deadline = Instant::now() + self.timeout;
        loop {
            match self.control.try_send(message) {
                Ok(()) => return Ok(()),
                Err(mpsc::TrySendError::Full(returned)) => {
                    message = returned;
                    if Instant::now() >= deadline {
                        return Err(message);
                    }
                    thread::park_timeout(Duration::from_micros(100));
                }
                Err(mpsc::TrySendError::Disconnected(returned)) => return Err(returned),
            }
        }
    }

    pub(in crate::distributed::remote_db) fn wake(&self) {
        // Coalescing: `Full` means a request is already pending, and the actor
        // drains every inbox after it receives one.
        let _ = self.control.try_send(ControlMsg::Wake);
    }

    /// The backlog threshold that wakes the tracker:
    /// the write path's ring-occupancy pre-wake forces a pass before an
    /// admission reserve can block on cursor-gated slot credits.
    pub(in crate::distributed::remote_db::write_core) fn cursor_wake_k(&self) -> usize {
        self.shared.cursor_wake_k
    }

    pub(in crate::distributed::remote_db) fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Raises the sticky failure for the actor to service between passes, and
    /// wakes it. Safe to call any number of times; the service is idempotent.
    pub(super) fn signal_failure(&self) {
        self.shared.fail_requested.store(true, Ordering::Release);
        self.wake();
    }

    /// True once the actor thread has left `run`. The local fail-stop fallback
    /// requires this: a timed-out request means the actor was busy, not gone.
    pub(in crate::distributed::remote_db) fn exited(&self) -> bool {
        self.shared.exited.load(Ordering::Acquire)
    }

    /// Sends one control request and waits for its reply, both bounded by the
    /// configured timeout. No caller holds a lock the actor needs.
    pub(in crate::distributed::remote_db) fn request<T>(
        &self,
        build: impl FnOnce(mpsc::SyncSender<T>) -> ControlMsg,
    ) -> Result<T, LocalDbError> {
        if self.stopped() {
            return Err(LocalDbError::new("publication actor stopped"));
        }
        let (reply, pending) = mpsc::sync_channel(1);
        self.send_control(build(reply))
            .map_err(|_| LocalDbError::new("publication control inbox or actor is unavailable"))?;
        let value = pending
            .recv_timeout(self.timeout)
            .map_err(|_| LocalDbError::new("publication actor did not answer past its deadline"))?;
        Ok(value)
    }

    /// Drains, publishes the residue, fails the floor and joins. Idempotent;
    /// the only path that stops the thread.
    pub(in crate::distributed::remote_db) fn stop_and_join(&self) {
        // Only one caller stops the thread. Nothing pairs with this swap, so it
        // needs no more than the one winner; the path is cold.
        if self.stopped.swap(true, Ordering::SeqCst) {
            return;
        }
        // Stop is a cold consumer of the tracker's progress: register while
        // waiting for the actor's reply, so a harvester still publishing
        // wakes the tracker between the drain and the join.
        let _cold = ColdWaiterGuard::new(&self.shared);
        // The flag makes the join independent of the stop message: the actor
        // checks it at the top of every turn, and the coalescing wake below
        // ends a blocking receive.
        self.shared.shut.store(true, Ordering::Release);
        self.wake();
        let (reply, pending) = mpsc::sync_channel(1);
        if self.send_control(ControlMsg::Stop { reply }).is_ok() {
            // The actor replies after its drain; a missed reply means it exited
            // already (panic), which is joined below.
            let _ = pending.recv_timeout(self.timeout);
        }
        let join = self
            .running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(Running { join }) = join {
            let _ = join.join();
        }
        // Confirmed exit: a caller may now install outcomes itself.
        self.shared.exited.store(true, Ordering::Release);
    }
}

impl Drop for PublisherHandle {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}
