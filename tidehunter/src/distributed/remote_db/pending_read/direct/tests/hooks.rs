//! The state and injections behind the hooks of the direct read path.
#![allow(clippy::expect_used, reason = "test code")]

use super::tests::fail_start;
use super::{
    ActiveCall, Client, LiveIo, LiveReadCache, LocalDbError, REQUEST_ID, ReadPlan, WaitNotify,
    deadline_error,
};
use parking_lot::Mutex;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};

const NO_OVERRIDE: i32 = i32::MIN;
/// Most owners a test service has.
const MAX_OWNERS: usize = 16;

type RingHook = Box<dyn FnOnce(&mut LiveIo) + Send>;

/// One-shot test pause: the read reports that it arrived, then waits.
type EntryPause = (mpsc::SyncSender<()>, mpsc::Receiver<()>);

type SubmittedPause = (mpsc::SyncSender<()>, mpsc::Receiver<bool>);

pub(in super::super) struct ReadHooks {
    /// `0`: no override; otherwise the byte budget plus one.
    max_bytes: AtomicUsize,
    /// Each owner's control client, shared with its control thread.
    clients: [OnceLock<Arc<Mutex<Client>>>; MAX_OWNERS],
    pub(super) rings_created: AtomicUsize,
    next_completion: AtomicI32,
    next_enter: AtomicI32,
    pub(super) next_eio_exhausted: AtomicBool,
    /// Runs on the ring of the next read before it submits.
    pub(super) next_ring: Mutex<Option<RingHook>>,
    pub(super) next_resolve_cold: AtomicBool,
    /// Resolve questions sent to the control actors.
    pub(super) resolves_sent: AtomicUsize,
    /// Wake the owner's waiters between the next blocked answer and its wait.
    pub(super) wake_before_blocked_wait: AtomicBool,
    /// Blocked waits that no wake ended before their slice.
    pub(super) slept_blocked_waits: AtomicUsize,
    /// One-shot pause of a read after its submission.
    pub(super) submitted_pause: Mutex<Option<SubmittedPause>>,
    pub(super) entry_pause: Mutex<Option<EntryPause>>,
    pub(super) stop_polls: AtomicUsize,
    /// Block bytes of the admitted calls, and their peak.
    held_blocks: AtomicUsize,
    pub(super) peak_blocks: AtomicUsize,
    pub(super) reaper_held: AtomicBool,
}

impl Default for ReadHooks {
    fn default() -> Self {
        Self {
            max_bytes: AtomicUsize::new(0),
            clients: Default::default(),
            rings_created: AtomicUsize::new(0),
            next_completion: AtomicI32::new(NO_OVERRIDE),
            next_enter: AtomicI32::new(NO_OVERRIDE),
            next_eio_exhausted: AtomicBool::new(false),
            next_ring: Mutex::default(),
            next_resolve_cold: AtomicBool::new(false),
            resolves_sent: AtomicUsize::new(0),
            wake_before_blocked_wait: AtomicBool::new(false),
            slept_blocked_waits: AtomicUsize::new(0),
            submitted_pause: Mutex::default(),
            entry_pause: Mutex::default(),
            stop_polls: AtomicUsize::new(0),
            held_blocks: AtomicUsize::new(0),
            peak_blocks: AtomicUsize::new(0),
            reaper_held: AtomicBool::new(false),
        }
    }
}

impl ReadHooks {
    pub(in super::super) fn max_bytes(&self, configured: usize) -> usize {
        match self.max_bytes.load(Ordering::Relaxed) {
            0 => configured,
            bytes => bytes - 1,
        }
    }

    pub(super) fn set_max_bytes(&self, bytes: usize) {
        self.max_bytes.store(bytes + 1, Ordering::Relaxed);
    }

    pub(super) fn client(&self, node: usize) -> Option<&Arc<Mutex<Client>>> {
        self.clients.get(node).and_then(OnceLock::get)
    }

    pub(in super::super) fn owner_starting(&self, client: &Arc<Mutex<Client>>) {
        self.clients
            .iter()
            .find(|slot| slot.set(Arc::clone(client)).is_ok())
            .expect("a test service has at most MAX_OWNERS owners");
    }

    pub(in super::super) fn owner_started(&self, node: usize) -> Result<(), LocalDbError> {
        let client = self.client(node).expect("a started owner was recorded");
        fail_start::check(node, client)
    }

    pub(in super::super) fn ring_created(&self) {
        self.rings_created.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn arm_completion(&self, result: i32) {
        self.next_completion.store(result, Ordering::SeqCst);
    }

    pub(super) fn arm_enter(&self, errno: i32) {
        self.next_enter.store(errno, Ordering::SeqCst);
    }

    fn take(cell: &AtomicI32) -> Option<i32> {
        let value = cell.swap(NO_OVERRIDE, Ordering::SeqCst);
        (value != NO_OVERRIDE).then_some(value)
    }

    pub(in super::super) fn resolve_cold(&self) -> bool {
        self.next_resolve_cold.load(Ordering::SeqCst)
    }

    pub(in super::super) fn take_resolve_cold(&self) -> bool {
        self.next_resolve_cold.swap(false, Ordering::SeqCst)
    }

    pub(in super::super) fn resolve_sent(&self) {
        // Relaxed: a count tests read after the call returned.
        self.resolves_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub(in super::super) fn take_wake_before_blocked_wait(&self) -> bool {
        self.wake_before_blocked_wait.swap(false, Ordering::SeqCst)
    }

    pub(in super::super) fn blocked_wait(&self, timed_out: bool) {
        if timed_out {
            self.slept_blocked_waits.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(in super::super) fn read_entered(&self) {
        // Taken before the wait: a parked read holds no lock.
        let pause = self.entry_pause.lock().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.recv();
        }
    }

    pub(in super::super) fn before_submit(&self, call: &mut ActiveCall<'_, '_>) {
        if let Some(result) = Self::take(&self.next_completion) {
            call.ring_mut()
                .override_completion_result(REQUEST_ID, result);
        }
        if let Some(errno) = Self::take(&self.next_enter) {
            call.ring_mut().override_enter_result(errno);
        }
        if let Some(hook) = self.next_ring.lock().take() {
            hook(call.ring_mut());
        }
        if self.next_eio_exhausted.swap(false, Ordering::SeqCst) {
            call.ring_mut().override_read_eio_exhausted(REQUEST_ID);
        }
    }

    pub(in super::super) fn submitted(
        &self,
        call: &mut ActiveCall<'_, '_>,
        now: &mut Instant,
    ) -> Result<(), LocalDbError> {
        let pause = self.submitted_pause.lock().take();
        let Some((entered, resume)) = pause else {
            return Ok(());
        };
        let _ = entered.send(());
        let expire = resume.recv().unwrap_or(false);
        // The test may have held the read past its deadline.
        *now = Instant::now();
        if expire {
            // As at an I/O deadline that expires before the completion is
            // harvested.
            let _ = call.ring_mut().submit_and_wait_reads(0, Duration::ZERO);
            call.quarantine();
            return Err(deadline_error("remote read I/O deadline expired"));
        }
        Ok(())
    }

    pub(in super::super) fn stop_polled(&self) {
        self.stop_polls.fetch_add(1, Ordering::Release);
    }

    pub(in super::super) fn reaper_held(&self, stopping: &AtomicBool) -> bool {
        let held = self.reaper_held.load(Ordering::SeqCst) && !stopping.load(Ordering::SeqCst);
        if held {
            thread::sleep(Duration::from_millis(1));
        }
        held
    }
}

/// A command only tests send to a control actor.
pub(in super::super) enum HookCommand {
    ForceControllerLost {
        reply: mpsc::SyncSender<()>,
    },
    FailNextResolve {
        kind: io::ErrorKind,
    },
    /// Takes the client lock and does nothing.
    Noop,
}

impl HookCommand {
    pub(in super::super) fn run(
        self,
        cache: &mut LiveReadCache,
        client: &Mutex<Client>,
        wait: &WaitNotify,
        publish: impl FnOnce(&LiveReadCache, &Client),
    ) {
        match self {
            Self::FailNextResolve { kind } => cache.fail_next_resolve_for_test(kind),
            Self::Noop => drop(client.lock()),
            Self::ForceControllerLost { reply } => {
                let client_guard = client.lock();
                cache.force_controller_lost_for_test();
                publish(cache, &client_guard);
                wait.notify_all();
                drop(client_guard);
                let _ = reply.try_send(());
            }
        }
    }
}

/// The block bytes one admitted call is counted with.
#[derive(Default)]
pub(in super::super) struct BlockCount(usize);

impl BlockCount {
    pub(in super::super) fn admit(&mut self, hooks: &ReadHooks, plan: &ReadPlan) {
        let bytes = plan.bytes();
        self.0 = bytes;
        // Relaxed: the RMW itself keeps the count exact; no data hangs on it.
        let held = hooks.held_blocks.fetch_add(bytes, Ordering::Relaxed) + bytes;
        hooks.peak_blocks.fetch_max(held, Ordering::Relaxed);
    }

    pub(in super::super) fn release(&mut self, hooks: &ReadHooks) {
        // Relaxed: a count; the test reads it after joining the readers.
        hooks
            .held_blocks
            .fetch_sub(std::mem::take(&mut self.0), Ordering::Relaxed);
    }
}
