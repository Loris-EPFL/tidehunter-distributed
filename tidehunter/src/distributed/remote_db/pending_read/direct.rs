//! Direct per-thread ring reads.
//!
//! One calling thread owns a private `io_uring` ring for one read call. It
//! submits every SQE of the call in one enter, waits with the call's deadline
//! and reaps its own completion. No other caller reaps for it.
//!
//! Shared state on the read path is limited to:
//! - the per-owner immutable grant snapshot (`ArcSwap`, read only);
//! - one active-reference count per distinct file slot of the call;
//! - the ring slot, claimed once per call;
//! - for a call with many block bytes, the byte gate (`super::admission`).
//!
//! The call borrows its file slots from the grant snapshot it holds. Its
//! counters are per thread or per ring slot and summed when read.
//!
//! Cold work (opening a grant, pinning an archive file, retiring a victim,
//! evicting a lost controller) runs on one owner control actor. A caller that
//! times out hands its ring, file-slot references and gate bytes to one bounded
//! reaper until the terminal CQE retires them.

use super::admission::{GateHold, byte_limits};
use super::{
    Frames, PositionHashBuilder, SPLIT, State, check_frame_bound, deadline_error, transport_error,
};
use crate::distributed::nvmeof::live_io::{
    LiveIo, LiveIoError, LiveIoResult, LiveIoStats, LiveSubmitOutcome, MAX_MERGE_MEMBERS, ReadPlan,
};
use crate::distributed::nvmeof::live_metrics::{LiveNvmeCounters, LiveNvmeMetrics};
use crate::distributed::nvmeof::live_namespace::retryable_lost_read;
use crate::distributed::sharded_counter::{SHARDS, shard};
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::live_read::{
    FileSlot, LiveReadCache, OwnerPins, WalFileOffsets, record_read_io_delta,
};
use crate::distributed::tcp::{Client, TcpError};
use crate::distributed::types::PhysicalValueAddress;
use arc_swap::{ArcSwap, Guard};
use parking_lot::{Condvar, Mutex};
use smallvec::SmallVec;
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, mpsc};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};
use tidehunter_sync_core::CacheLine;
use tidehunter_sync_core::admission::{Claim, OwnerBytes, RingPools};
use tidehunter_sync_core::read::ActiveCalls;

/// One page is at most 256 members and merges only shrink it.
const READ_RING_ENTRIES: usize = 256;
/// Block bytes of the largest member: its frame plus alignment padding.
const MAX_MEMBER_BLOCK_BYTES: usize = crate::distributed::MAX_FRAME_BYTES + 3 * 4096;
const LIVE_BLOCK_SIZE: u32 = 4096;

/// Fail-stop bound of a quarantined ring: the reaper never frees a buffer
/// before its terminal CQE, so past this bound it aborts the process.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);
/// On a missed eventfd wake, a waiter rechecks the snapshot/control state
/// after this slice instead of sleeping until its deadline.
const OWNER_WAKE_SLICE: Duration = Duration::from_millis(5);
/// Retry an idempotent read once after a verifiably lost controller.
const MAX_CONTROLLER_LOSSES: u8 = 1;
/// Submission-time retries when the ring reports no free credit.
const MAX_START_RETRIES: u8 = 2;
/// Bounded re-resolve attempts when a retiring file slot wins the race.
const MAX_RETIRE_RACES: u32 = 64;
/// Bounded control-actor resolve rounds for one cold command.
const MAX_RESOLVE_ROUNDS: u32 = 16;
/// Resolves a control actor handles before it publishes the snapshot again,
/// while more are queued.
const RESOLVE_PUBLISH_BATCH: u32 = 64;
/// Control mailbox slots beyond the admitted read bound for quiesce/evict
/// commands. The mailbox total is `max_pending_reads + CONTROL_SLACK`.
const CONTROL_SLACK: usize = 16;
const REQUEST_ID: u64 = 1;

mod actor;
mod call;
#[cfg_attr(not(test), path = "direct/hooks.rs")]
#[cfg_attr(test, path = "direct/tests/hooks.rs")]
mod hooks;
mod mailbox;
mod read;
mod reaper;
mod resolve;
mod slab;
mod snapshot;

use actor::*;
use call::*;
use hooks::{BlockCount, HookCommand, ReadHooks};
use mailbox::*;
use reaper::*;
use slab::*;
use snapshot::*;

/// Dense lookup key of one file slot: `(generation, partition, file)`.
type FileKey = (u64, u32, u64);

thread_local! {
    /// Per-thread ring slot hint. A TLS read/write only, never a shared line.
    static RING_HINT: Cell<usize> = const { Cell::new(0) };
}

/// Startup inputs for one owner control actor.
pub(super) struct OwnerStartup {
    pub(super) client: Arc<Mutex<Client>>,
    pub(super) owner_pins: Arc<OwnerPins>,
}

/// Bounded per-thread read engine of one read service.
pub(super) struct DirectReads {
    state: Arc<State>,
    owners: Arc<Box<[OwnerControl]>>,
    io_timeouts: Box<[Option<Duration>]>,
    slab: Arc<RingSlab>,
    reaper: Arc<ReaperShared>,
    reaper_thread: Mutex<Option<JoinHandle<()>>>,
    control_threads: Mutex<Vec<JoinHandle<()>>>,
    wal_file_bytes: u64,
    timeout: Duration,
    epoch: u64,
    /// Calls in progress, one shard per thread. `stop` waits for all of them,
    /// also for a call that holds no ring.
    active_reads: ActiveCalls,
    stop_done: AtomicBool,
    stop_failed: AtomicBool,
}

impl DirectReads {
    pub(super) fn request_budget(&self, configured: usize) -> usize {
        self.slab.hooks.max_bytes(configured)
    }
    #[allow(
        clippy::too_many_arguments,
        reason = "the service construction takes the read geometry and owner startup once"
    )]
    pub(super) fn new(
        state: Arc<State>,
        epoch: u64,
        wal_file_bytes: u64,
        max_requests: usize,
        max_bytes: usize,
        grant_capacity: usize,
        timeout: Duration,
        startup: Vec<OwnerStartup>,
    ) -> Result<Self, LocalDbError> {
        let (metrics, shared_counters) = startup.first().map_or((None, None), |owner| {
            let (counters, _, _, _, metrics) = owner.client.lock().read_context();
            (metrics, counters)
        });
        let slab = Arc::new(RingSlab::new(
            max_requests,
            startup.len(),
            max_bytes,
            metrics,
            shared_counters,
        ));
        // Poison and stop close the pool so every parked checkout returns
        // without waiting for a slot that a dead authority will never return.
        *state.direct_pool.lock() = Some(Arc::clone(&slab.pool));
        let owners_count = startup.len();
        let mailbox_capacity = max_requests.saturating_add(CONTROL_SLACK).max(1);
        let mut owners = Vec::with_capacity(owners_count);
        let mut actors = StartingActors::default();
        let mut io_timeouts = Vec::with_capacity(owners_count);
        let mut prepared: Vec<_> = startup
            .into_iter()
            .map(|OwnerStartup { client, owner_pins }| {
                let mut cache = LiveReadCache::for_control();
                let (counters, io_timeout, connect_timeout_ms) = {
                    let client_guard = client.lock();
                    let (counters, io_timeout, _pool, connect_timeout_ms, _metrics) =
                        client_guard.read_context();
                    (counters, io_timeout, connect_timeout_ms)
                };
                cache.set_read_context(counters, connect_timeout_ms);
                cache.set_wal_file_bytes(wal_file_bytes);
                cache.set_grant_capacity(grant_capacity);
                cache.set_owner_pins(Arc::clone(&owner_pins));
                cache.set_authority_handle(Arc::clone(&state.serving_generation));
                (client, owner_pins, cache, io_timeout, connect_timeout_ms)
            })
            .collect();
        // Owners connect in parallel: the open waits for the slowest one, not
        // for their sum.
        thread::scope(|scope| {
            let state = &*state;
            let mut handles = Vec::with_capacity(owners_count);
            for (client, _, cache, ..) in &mut prepared {
                let handle = thread::Builder::new()
                    .name("wal-read-prefetch".into())
                    .spawn_scoped(scope, move || prefetch_owner(state, epoch, client, cache))
                    .map_err(LocalDbError::component)?;
                handles.push(handle);
            }
            handles.into_iter().try_for_each(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            })
        })?;
        for (node, (client, owner_pins, cache, io_timeout, connect_timeout_ms)) in
            prepared.into_iter().enumerate()
        {
            let snapshot = Arc::new(ArcSwap::from_pointee(GrantSnapshot::default()));
            let session = Arc::new(AtomicU64::new(0));
            let retire_pending = Arc::new(AtomicBool::new(false));
            let wait = Arc::new(WaitNotify::new());
            let mailbox = Arc::new(Mailbox::new(mailbox_capacity));
            let owner_control = OwnerControl {
                mailbox: Arc::clone(&mailbox),
                snapshot: Arc::clone(&snapshot),
                session: Arc::clone(&session),
                pins: Arc::clone(&owner_pins),
                wait: Arc::clone(&wait),
                retire_pending: Arc::clone(&retire_pending),
            };
            slab.hooks.owner_starting(&client);
            actors.mailboxes.push(Arc::clone(&mailbox));
            owners.push(owner_control);
            io_timeouts.push(io_timeout);
            let authority = Arc::clone(&state.serving_generation);
            let mailbox_for_thread = Arc::clone(&mailbox);
            let wait_for_thread = Arc::clone(&wait);
            let session_for_thread = Arc::clone(&session);
            let state_for_thread = Arc::clone(&state);
            let handle = thread::Builder::new()
                .name(format!("wal-read-control-{node}"))
                .spawn(move || {
                    mailbox_for_thread.register_actor();
                    let panic_state = Arc::clone(&state_for_thread);
                    let panic_mailbox = Arc::clone(&mailbox_for_thread);
                    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                        run_owner_control(
                            cache,
                            client,
                            epoch,
                            authority,
                            snapshot,
                            session_for_thread,
                            retire_pending,
                            mailbox_for_thread,
                            wait_for_thread,
                            connect_timeout_ms,
                            &state_for_thread,
                        );
                    }));
                    if result.is_err() {
                        panic_state.poison();
                        panic_mailbox.close();
                    }
                })
                .map_err(LocalDbError::component)?;
            actors.threads.push(handle);
            slab.hooks.owner_started(node)?;
        }
        let owners = Arc::new(owners.into_boxed_slice());
        let wake_fd = crate::distributed::sys::eventfd().map_err(LocalDbError::component)?;
        let reaper = Arc::new(ReaperShared {
            queue: Mutex::new(VecDeque::with_capacity(slab.pool.slots().min(64))),
            wake: wake_fd,
            stop: AtomicBool::new(false),
            slab: Arc::clone(&slab),
            state: Arc::clone(&state),
            owners: Arc::clone(&owners),
        });
        let reaper_for_thread = Arc::clone(&reaper);
        let reaper_thread = thread::Builder::new()
            .name("wal-read-reaper".into())
            .spawn(move || run_reaper(&reaper_for_thread))
            .map_err(LocalDbError::component)?;
        Ok(Self {
            state,
            owners,
            io_timeouts: io_timeouts.into_boxed_slice(),
            slab,
            reaper,
            reaper_thread: Mutex::new(Some(reaper_thread)),
            control_threads: Mutex::new(std::mem::take(&mut actors.threads)),
            wal_file_bytes,
            timeout,
            epoch,
            active_reads: ActiveCalls::new(SHARDS),
            stop_done: AtomicBool::new(false),
            stop_failed: AtomicBool::new(false),
        })
    }

    /// Retire the victim file slots of one archive generation. Waits on the
    /// owner pin retirement wake and retries while a deferred slot drains.
    pub(super) fn evict_retirement_grants(
        &self,
        node: usize,
        generation: u64,
        files: &WalFileOffsets,
    ) -> bool {
        let Some(owner) = self.owners.get(node) else {
            return false;
        };
        let deadline = Instant::now() + self.timeout;
        loop {
            if Instant::now() >= deadline {
                return false;
            }
            let (reply, responses) = mpsc::sync_channel(1);
            let command = ControlCommand::EvictRetirement {
                generation,
                files: files.clone(),
                reply,
            };
            match owner.send(command, deadline) {
                Ok(()) => {}
                Err(_) => return false,
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            match responses.recv_timeout(remaining) {
                Ok(Ok(true)) => return true,
                Ok(Ok(false)) | Ok(Err(_)) => {}
                Err(mpsc::RecvTimeoutError::Timeout)
                | Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return false;
                }
            }
            if Instant::now() >= deadline {
                return false;
            }
            let now = Instant::now();
            let until = deadline.min(now + OWNER_WAKE_SLICE);
            let observed = owner.wait.generation();
            owner.wait.wait_changed(observed, until);
        }
    }

    /// Close every owner control cache and release its idle pins.
    pub(super) fn quiesce(&self) -> Result<(), LocalDbError> {
        let deadline = Instant::now() + self.timeout;
        for owner in self.owners.iter() {
            let (reply, responses) = mpsc::sync_channel(1);
            match owner.send(ControlCommand::Quiesce { reply }, deadline) {
                Ok(()) => {}
                Err(ControlSendError::Closed) => {
                    return Err(LocalDbError::new("read control actor stopped"));
                }
                Err(ControlSendError::TimedOut) => {
                    return Err(LocalDbError::new(
                        "live read grant drain is busy; retry retirement",
                    ));
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(LocalDbError::new(
                    "live read grant drain timed out; retry retirement",
                ));
            }
            match responses.recv_timeout(remaining) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(LocalDbError::new(error.to_string())),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(LocalDbError::new(
                        "live read grant drain timed out; retry retirement",
                    ));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(LocalDbError::new(
                        "live read grant drain lost a control actor",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Stop the pool, wait for active calls, quiesce every owner, then join
    /// the control actors and reaper. Never queue a ring or a command to an
    /// actor that has already exited.
    pub(super) fn stop(&self) -> Result<(), LocalDbError> {
        if self.stop_done.swap(true, Ordering::AcqRel) {
            return if self.stop_failed.load(Ordering::Acquire) {
                Err(LocalDbError::new("live read stop previously failed"))
            } else {
                Ok(())
            };
        }
        self.state.stopped.store(true, Ordering::SeqCst);
        self.slab.pool.close();
        self.state.gate.close();
        let deadline = Instant::now() + self.timeout;
        while !self.active_reads.idle() && Instant::now() < deadline {
            self.slab.hooks.stop_polled();
            thread::sleep(Duration::from_micros(100));
        }
        if !self.active_reads.idle() {
            let message = "live read stop timed out with active callers";
            super::super::record_first_failure(
                &self.state.first_failure,
                None,
                None,
                "live_read_stop",
                &message,
            );
            self.stop_failed.store(true, Ordering::Release);
            self.state.poison();
            return Err(LocalDbError::new(message));
        }
        // Drain quarantined rings while the owner actors can still process
        // their deferred retirements.
        self.reaper.stop.store(true, Ordering::SeqCst);
        let _ = crate::distributed::sys::signal_eventfd(self.reaper.wake.as_raw_fd());
        if let Some(handle) = self.reaper_thread.lock().take() {
            let _ = handle.join();
        }
        // One quiesce pass, after the reaper released every file slot. An
        // error is reported after the actors are shut down; it is never
        // retried into a hang.
        let quiesce_error = match self.quiesce() {
            Ok(()) => None,
            Err(error) => {
                if !error.message().contains("control actor stopped") {
                    self.state.poison();
                }
                Some(error)
            }
        };
        let shutdown_deadline = Instant::now() + self.timeout;
        for owner in self.owners.iter() {
            let (reply, responses) = mpsc::sync_channel(1);
            let sent = owner
                .send(ControlCommand::Shutdown { reply }, shutdown_deadline)
                .is_ok();
            if sent {
                let remaining = shutdown_deadline.saturating_duration_since(Instant::now());
                if responses.recv_timeout(remaining).is_err() {
                    owner.mailbox.close();
                }
            } else {
                owner.mailbox.close();
            }
        }
        let mut threads = self.control_threads.lock();
        let mut join_failed = false;
        for handle in threads.drain(..) {
            if handle.join().is_err() {
                join_failed = true;
            }
        }
        drop(threads);
        if join_failed {
            self.stop_failed.store(true, Ordering::Release);
            return Err(LocalDbError::new(
                "live read control actor panicked on stop",
            ));
        }
        if let Some(error) = quiesce_error {
            self.stop_failed.store(true, Ordering::Release);
            return Err(error);
        }
        Ok(())
    }
}

/// Whether an owner asked at `asked` with a deadline of `until` had at least
/// half of `bound` to answer.
fn had_time(asked: Instant, until: Instant, bound: Duration) -> bool {
    until.saturating_duration_since(asked) >= bound / 2
}

#[cfg(test)]
#[path = "direct/tests/access.rs"]
mod access;
#[cfg(test)]
pub(super) mod tests;
