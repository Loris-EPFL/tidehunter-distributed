//! Durable cut of Native-tier writes (durable-prefix recovery).
//!
//! A Native acknowledgement waits for the owner page cache, not for an fsync,
//! as in single-node. One WAL loses at most a suffix after a power loss. With
//! one WAL per owner, each owner can lose a different suffix, so plain recovery
//! can keep a later batch and lose an earlier one. Recovery stops at the first
//! missing batch in version order and keeps the exact prefix before it; a
//! recorded `truncations` entry `{epoch, next}` rejects every batch of that
//! epoch at or above `next`, so a discarded batch never returns. When a
//! retained epoch ends below its recorded end, every newer epoch is rejected
//! and recorded at its start.
//!
//! The open-time record (format 3) holds only `format`, `database` and
//! `truncations`; open persists it only when its entries change. The serving
//! epoch's cut is in memory: exclusive end below every batch of the epoch is
//! synced on its owner. It is min(published floor, synced end of every owner
//! that holds a receipted batch its last report does not cover); an idle owner
//! does not pin it. The minimum is O(owners) at report cadence, never on the
//! write path; the write path stores one atomic per receipt group and one per
//! publication call. The actor advances the in-memory cut without rewriting
//! the record.
//!
//! Owners sync at each finished WAL fragment on their own, as native. The
//! coordinator asks them to sync only for a waiter: a control-region store,
//! which waits for every version allocated before it, and an explicit flush.
//! There is no age or byte bound.
//!
//! Threads: one poller per owner (`value-wal-durable-{partition}`) on its own
//! plain connection, and one actor (`value-wal-durable-cut`). A poller parks
//! until a waiter nudges it. The actor owns the tracker and the in-memory cut.
//! The cut advances only from owner-reported synced ends; no caller certifies a
//! prefix.

use super::super::storage::{
    LocalDbError, StorageError, decode_metadata, encode_metadata, install_metadata, read_metadata,
    read_metadata_payload,
};
use super::super::tcp::{
    Client, DURABLE_PROGRESS_MAX_WAIT, DurableProgressReport, TcpError, WakeFd,
};
use super::super::types::BatchVersion;
use super::write_core::publisher_actor::{ColdWaiterGuard, PublisherShared};
use hooks::PollHooks;
use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// A waiter whose target is not covered nudges the owners again after this
/// time: a poll that raced the first nudge may have consumed it.
const RENUDGE: Duration = Duration::from_secs(1);
/// Poller backoff after a failed connect or poll.
const RETRY: Duration = Duration::from_secs(1);

/// Pure cut state of one epoch. Owned by the actor.
pub(super) struct Tracker {
    /// One above each owner's reported synced sequence.
    synced: Vec<u64>,
    /// Highest cut known valid, computed from the published floor and owner
    /// synced reports. Never decreases.
    target: u64,
}

impl Tracker {
    pub(super) fn new(owners: usize) -> Self {
        Self {
            synced: vec![0; owners],
            target: 0,
        }
    }

    pub(super) fn report(&mut self, owner: usize, synced_next: u64) {
        if let Some(synced) = self.synced.get_mut(owner) {
            *synced = (*synced).max(synced_next);
        }
    }

    /// Recompute the cut from the published floor and the receipted ends.
    /// `receipted[o]` is one above the highest sequence receipted by owner `o`;
    /// it must be read after `published_next` (see [`Shared::published`]).
    pub(super) fn evaluate(&mut self, published_next: u64, receipted: &[u64]) -> u64 {
        let cut = self
            .synced
            .iter()
            .zip(receipted)
            .filter(|&(&synced, &receipted)| receipted > synced)
            .fold(published_next, |cut, (&synced, _)| cut.min(synced));
        self.target = self.target.max(cut);
        self.target
    }
}

/// Per-owner atomics, padded so that owner workers do not share a cache line.
#[repr(align(64))]
#[derive(Default)]
struct OwnerShared {
    /// One above the highest receipted sequence. Written by the owner worker.
    receipted: AtomicU64,
    /// One above the reported synced sequence. Written by the poller.
    synced: AtomicU64,
    /// Byte end of the owner's serving stream it has reported as synced.
    /// Written by the poller before `synced`.
    synced_end: AtomicU64,
    /// Set by a waiter, consumed by the poller's next poll.
    nudge: AtomicBool,
    hooks: PollHooks,
}

#[derive(Default)]
struct Counters {
    reports: AtomicU64,
    nudges: AtomicU64,
    persists: AtomicU64,
    persist_failures: AtomicU64,
    poll_failures: AtomicU64,
    certifications: AtomicU64,
    /// Syncs requested by `wait_through` callers (explicit flushes and
    /// relocation copies).
    targeted_syncs: AtomicU64,
}

struct Shared {
    epoch: u64,
    /// The publisher's exclusive contiguous floor. Written by the publication
    /// actor after it advanced the applied cut.
    published: AtomicU64,
    /// The consistent prefix (exclusive): every batch of `epoch` below
    /// it is synced on its owner. Written by the actor after it read
    /// the published floor and every owner's receipted end, so it never exceeds
    /// the floor; monotone. Zero means "no batch covered yet".
    consistent: AtomicU64,
    owners: Box<[OwnerShared]>,
    /// Control wake of each owner poller, one bounded (capacity 1) channel per
    /// owner. Sender: [`Shared`], from the nudge paths and [`DurableCut::stop`];
    /// receiver: that owner's poller. A nudge and a stop both use it, and the
    /// poller re-reads its stop and nudge flags on every wake, so a queued wake
    /// stands for a pending one of either. Full queue: a wake is already
    /// pending, so `try_send` drops the new one and no sender blocks or
    /// allocates. Shutdown: `stopping` is set (Release) before the wakes and the
    /// poller exits on it, so a wake that races the stop is still observed as a
    /// stop; the senders live in `Shared`, the receivers in the pollers it
    /// joins.
    poller_wakes: Box<[mpsc::SyncSender<()>]>,
    /// Set by [`DurableCut::stop`] before its wakes: the only reason a wake ends
    /// a poller.
    stopping: AtomicBool,
    /// Wakes `wait_through`: notified by the actor after each cut advance.
    advanced: Mutex<()>,
    advanced_cv: Condvar,
    /// Set once when an owner reports a terminal persistence failure: the cut
    /// can never advance, so waiters fail closed instead of timing out. Read
    /// and written under `advanced` with `advanced_cv`, so a waiter that
    /// checked and parked cannot miss the wake.
    failure: Mutex<Option<String>>,
    counters: Counters,
    /// Parallel publication only: the publisher's shared state, so
    /// `wait_through` registers a cold waiter and re-wakes the tracker on
    /// each nudge tick. `None` when the cut was started without a publisher
    /// (tests); the guard and wake are no-ops then.
    publisher: Option<Arc<PublisherShared>>,
    /// What the actor has to do, set by [`Shared::wake_actor`] and by stop.
    /// A leaf lock: the actor releases it before it evaluates.
    events: Mutex<Events>,
    events_cv: Condvar,
    /// Running [`DurableCut::wait_through`] calls. While one waits, the
    /// publisher wakes the actor after it advanced the floor.
    waiters: AtomicUsize,
}

impl Shared {
    fn bump(counter: &AtomicU64) {
        // Relaxed: independent diagnostic counter.
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Non-blocking wake of one owner poller. A full queue already holds a
    /// wake for it, and the poller re-reads every flag on each wake.
    fn wake_poller(&self, owner: usize) {
        if let Some(wake) = self.poller_wakes.get(owner) {
            let _ = wake.try_send(());
        }
    }

    /// Ask the actor to evaluate again. Wakes before its evaluation coalesce.
    fn wake_actor(&self) {
        self.events.lock().pending = true;
        self.events_cv.notify_one();
    }

    /// Whether a stop is in progress. Acquire pairs with the Release store in
    /// `DurableCut::stop`, before its wakes.
    fn stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }

    /// Mark the cut failed because an owner reported a terminal persistence
    /// failure. The lock order is `advanced` then `failure`, the same as
    /// `wait_through`, so the wake cannot race a waiter's predicate check.
    fn fail_cut(&self, reason: String) {
        let _guard = self.advanced.lock();
        *self.failure.lock() = Some(reason);
        self.advanced_cv.notify_all();
    }

    /// Park until a control wake, `wait`, or a stop. True when stopping. A
    /// wake that is not a stop is a nudge: the caller re-reads its flags.
    fn park(&self, control: &mpsc::Receiver<()>, wait: Option<Duration>) -> bool {
        // Err: a timeout, or every sender is gone with the `DurableCut`.
        let _ = match wait {
            Some(wait) => control.recv_timeout(wait).ok(),
            None => control.recv().ok(),
        };
        self.stopping()
    }
}

/// Diagnostic snapshot of the durable cut. Counters are weakly consistent.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DurableCutStats {
    /// False when no durable-cut service is attached.
    pub enabled: bool,
    pub epoch: u64,
    /// In-memory exclusive cut: every batch of `epoch` below this sequence is
    /// synced. The open-time record holds truncations only.
    pub persisted_next: u64,
    pub reports: u64,
    pub nudges: u64,
    pub persists: u64,
    pub persist_failures: u64,
    pub poll_failures: u64,
    /// Successful [`DurableCut::wait_through`] waits (explicit flushes and
    /// relocation copy barriers) that observed the cut covering their target.
    pub certifications: u64,
    /// Targeted syncs requested by `wait_through` callers (explicit flushes
    /// and relocation copies).
    pub targeted_syncs: u64,
}

#[derive(Default)]
struct Events {
    /// A report, a waiter or the floor may have moved the cut.
    pending: bool,
    /// Evaluate once more and exit; set after every poller joined.
    stop: bool,
}

/// Counts one waiting [`DurableCut::wait_through`] call.
struct Waiter<'a>(&'a AtomicUsize);

impl<'a> Waiter<'a> {
    fn register(waiters: &'a AtomicUsize) -> Self {
        // SeqCst: see `DurableCut::published`.
        waiters.fetch_add(1, Ordering::SeqCst);
        Self(waiters)
    }
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        // A publisher that still sees it wakes the actor once more, harmlessly.
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Running {
    /// One stop wake and handle per poller. The wake interrupts a parked
    /// progress wait; it is never drained. A nudge reuses the poller's control
    /// wake ([`Shared::poller_wakes`]), not this one.
    pollers: Vec<(Arc<WakeFd>, JoinHandle<()>)>,
    actor: JoinHandle<()>,
}

/// Coordinator side of the durable cut for one serving epoch.
pub(in crate::distributed::remote_db) struct DurableCut {
    shared: Arc<Shared>,
    // Cold: taken by stop only.
    running: Mutex<Option<Running>>,
}

/// One owner endpoint as the poller needs it. `connect` opens the dedicated
/// progress lane (`Client::connect_progress_shared`) with the poller's stop wake.
pub(super) struct PollTarget {
    pub partition: u32,
    pub connect: Box<dyn Fn(Arc<WakeFd>) -> Result<Client, TcpError> + Send>,
}

impl DurableCut {
    /// Start the pollers and the actor of `epoch`. The cut is in memory; open
    /// persists the truncations record only when its entries change.
    pub(super) fn start(
        epoch: u64,
        targets: Vec<PollTarget>,
        publisher: Option<Arc<PublisherShared>>,
    ) -> Result<Self, LocalDbError> {
        // Open every first session now, before open returns: the owner has no
        // write of this epoch yet, so the first session cannot cover one.
        let mut targets = targets
            .into_iter()
            .map(|target| match WakeFd::for_progress("poller stop wake") {
                Ok(stop) => Ok((target, Arc::new(stop))),
                Err(error) => Err(LocalDbError::new(format!(
                    "durable cut session to partition {}: {error}",
                    target.partition
                ))),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let clients = super::endpoint_map(&mut targets, |_, (target, stop)| {
            (target.connect)(stop.clone()).map_err(|error| {
                LocalDbError::new(format!(
                    "durable cut session to partition {}: {error}",
                    target.partition
                ))
            })
        })?;
        let owners = targets.len();
        let (poller_wakes, poller_controls): (Vec<_>, Vec<_>) =
            (0..owners).map(|_| mpsc::sync_channel(1)).unzip();
        let shared = Arc::new(Shared {
            epoch,
            published: AtomicU64::new(0),
            consistent: AtomicU64::new(0),
            owners: (0..owners).map(|_| OwnerShared::default()).collect(),
            poller_wakes: poller_wakes.into_boxed_slice(),
            stopping: AtomicBool::new(false),
            advanced: Mutex::new(()),
            advanced_cv: Condvar::new(),
            failure: Mutex::new(None),
            counters: Counters::default(),
            publisher,
            events: Mutex::new(Events::default()),
            events_cv: Condvar::new(),
            waiters: AtomicUsize::new(0),
        });
        let actor_shared = shared.clone();
        let actor = thread::Builder::new()
            .name("value-wal-durable-cut".to_owned())
            .spawn(move || run_actor(&actor_shared, Tracker::new(owners)))
            .map_err(LocalDbError::component)?;
        let cut = Self {
            shared: shared.clone(),
            running: Mutex::new(Some(Running {
                pollers: Vec::with_capacity(owners),
                actor,
            })),
        };
        for (owner, (((target, wake), control), client)) in targets
            .into_iter()
            .zip(poller_controls)
            .zip(clients)
            .enumerate()
        {
            let shared = shared.clone();
            let poller_wake = wake.clone();
            let handle = thread::Builder::new()
                .name(format!("value-wal-durable-{}", target.partition))
                .spawn(move || {
                    poll_owner(owner, &target, client, &shared, (&control, &poller_wake));
                })
                .map_err(LocalDbError::component)?;
            if let Some(running) = cut.running.lock().as_mut() {
                running.pollers.push((wake, handle));
            }
        }
        Ok(cut)
    }

    /// Owner worker, before publication: `next` is one above the highest
    /// sequence of this receipt group.
    pub(super) fn receipted(&self, owner: usize, next: u64) {
        if let Some(state) = self.shared.owners.get(owner) {
            // Release, before the worker hands these receipts to the
            // publication actor: a cut reader that observes a floor covering
            // this receipt also observes it.
            state.receipted.fetch_max(next, Ordering::Release);
        }
    }

    /// Publication actor, after its contiguous prefix advanced and before the
    /// floor's `Release` store ([`super::floor::PublishedFloor::advance`] runs
    /// after `publish_pass` returns, in the actor's `pass`).
    pub(super) fn published(&self, next: u64) {
        // A reader loads this first, then the receipted ends: the receipt
        // stores of every batch below `next` happen before this store (each was
        // made before its worker handed the receipt to the publication actor,
        // which stores only after it received them), so it never sees a floor
        // without its receipts. SeqCst with the waiter count below: either this
        // load sees a waiter and wakes the actor, or the actor, woken by that
        // waiter after it registered, sees this floor.
        self.shared.published.fetch_max(next, Ordering::SeqCst);
        if self.shared.waiters.load(Ordering::SeqCst) > 0 {
            self.shared.wake_actor();
        }
    }

    /// Active, bounded wait for the in-memory cut to cover `next`: every batch
    /// of this epoch below it is synced on its owner. A control-region store and
    /// an explicit flush use it.
    ///
    /// The wait first raises every lagging owner's nudge flag, so each poller
    /// asks its owner to sync now, then parks on the actor's advance
    /// notification. While the cut has not covered `next` the flag is raised
    /// again once per [`RENUDGE`] (a failed poll re-arms itself, but a poll that
    /// raced the first request could have consumed it). Call it after `next`
    /// is published: then the first nudge covers every batch below it.
    ///
    /// `stop` is read on each wake: every [`RENUDGE`] at the latest, and at once
    /// after [`Self::wake_waiters`]. It runs under the wait lock.
    ///
    /// # Errors
    /// [`LocalDbError::durable_cut_failed`] when an owner reported a terminal
    /// persistence failure: the cut can never advance, so the caller must fail
    /// closed. The error of `stop`. Otherwise `timeout` elapsed first and the
    /// error is retryable: nothing is rolled back.
    pub(super) fn wait_through(
        &self,
        next: u64,
        timeout: Duration,
        stop: impl Fn() -> Result<(), LocalDbError>,
    ) -> Result<(), LocalDbError> {
        let shared = &self.shared;
        // Parallel publication: the consistent cut advances only on tracker
        // passes, and those wakes are batched behind the cursor backlog.
        // Register as a cold waiter (harvesters wake the tracker on every
        // publish meanwhile), wake on entry, and re-wake on each nudge tick:
        // the nudge park is this waiter's slice, so a missed or coalesced-
        // away wake can never strand the wait until the timeout.
        let _cold = ColdWaiterGuard::option(shared.publisher.as_deref());
        // Registered before the wake: see `published`.
        let _waiter = Waiter::register(&shared.waiters);
        shared.wake_actor();
        let deadline = Instant::now() + timeout;
        let mut guard = shared.advanced.lock();
        let mut nudge_at = Instant::now();
        loop {
            if shared.stopping() {
                return Err(LocalDbError::new("durable cut stopped"));
            }
            if let Some(reason) = shared.failure.lock().clone() {
                return Err(LocalDbError::durable_cut_failed(reason));
            }
            // Acquire pairs with the actor's Release store of the in-memory cut.
            if shared.consistent.load(Ordering::Acquire) >= next {
                Shared::bump(&shared.counters.certifications);
                return Ok(());
            }
            stop()?;
            let now = Instant::now();
            if now >= deadline {
                return Err(LocalDbError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    format!("durable cut did not cover sequence {next} within {timeout:?}"),
                ));
            }
            if now >= nudge_at {
                for (owner, state) in shared.owners.iter().enumerate() {
                    // An owner whose reported receipts are already synced has
                    // nothing to persist for this barrier. Do not issue it a
                    // round trip or a sync request.
                    let receipted = state.receipted.load(Ordering::Acquire);
                    let synced = state.synced.load(Ordering::Acquire);
                    if receipted <= synced {
                        continue;
                    }
                    state.hooks.nudged();
                    // AcqRel pairs with the poller's swap. Counted only when the
                    // flag was clear.
                    if !state.nudge.swap(true, Ordering::AcqRel) {
                        Shared::bump(&shared.counters.nudges);
                    }
                    // The flag is read only after a wake.
                    shared.wake_poller(owner);
                }
                Shared::bump(&shared.counters.targeted_syncs);
                // Re-wake the tracker on this slice tick; parallel-publication
                // only, no-op in default mode.
                if let Some(publisher) = &shared.publisher {
                    publisher.wake_tracker();
                }
                // Bounds any missed actor wake by one tick.
                shared.wake_actor();
                nudge_at = now + RENUDGE;
            }
            let _ = shared
                .advanced_cv
                .wait_until(&mut guard, deadline.min(nudge_at));
        }
    }

    /// Wakes every waiter so it re-reads its stop condition.
    pub(super) fn wake_waiters(&self) {
        let _advanced = self.shared.advanced.lock();
        self.shared.advanced_cv.notify_all();
    }

    /// The last synced byte end `owner` reported for its serving stream; zero
    /// before the first report. It only rises.
    pub(super) fn synced_end(&self, owner: usize) -> Option<&AtomicU64> {
        self.shared.owners.get(owner).map(|state| &state.synced_end)
    }

    /// The consistent prefix (exclusive): every batch of this epoch below it is
    /// synced on its owner.
    pub(super) fn covered_next(&self) -> u64 {
        // Without a waiter a floor advance alone does not wake the actor: this
        // wake lets the next read see the cut at today's floor.
        self.shared.wake_actor();
        // Acquire pairs with the actor's Release store of the cut.
        self.shared.consistent.load(Ordering::Acquire)
    }

    pub(super) fn stats(&self) -> DurableCutStats {
        let persisted_next = self.covered_next();
        let counters = &self.shared.counters;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        DurableCutStats {
            enabled: true,
            epoch: self.shared.epoch,
            persisted_next,
            reports: load(&counters.reports),
            nudges: load(&counters.nudges),
            persists: load(&counters.persists),
            persist_failures: load(&counters.persist_failures),
            poll_failures: load(&counters.poll_failures),
            certifications: load(&counters.certifications),
            targeted_syncs: load(&counters.targeted_syncs),
        }
    }

    /// Stop and join every thread. Idempotent. The stop flag is set before the
    /// wakes; the stop wake ends a parked progress wait at once, and the control
    /// wake ends an idle park.
    pub(super) fn stop(&self) {
        let Some(running) = self.running.lock().take() else {
            return;
        };
        // Set the stop flag under the waiters' lock and wake them: a waiter
        // checks stopping under the same lock, so it either sees the flag or
        // parks and is notified here, never waiting for its timeout.
        {
            let _guard = self.shared.advanced.lock();
            self.shared.stopping.store(true, Ordering::Release);
            self.shared.advanced_cv.notify_all();
        }
        for ((wake, poller), control) in running.pollers.into_iter().zip(&self.shared.poller_wakes)
        {
            // Cannot fail (a full eventfd counter is already readable); a lost
            // wake would only delay this stop to the owner's poll deadline.
            let _ = wake.signal();
            // Blocking, unlike a nudge: an idle park has no timeout, so it must
            // receive a token sent after `stopping`. A full queue drains because
            // the poller receives or exits; Err: it already exited.
            let _ = control.send(());
            if poller.join().is_err() {
                Shared::bump(&self.shared.counters.poll_failures);
            }
        }
        self.shared.events.lock().stop = true;
        self.shared.events_cv.notify_one();
        if running.actor.join().is_err() {
            Shared::bump(&self.shared.counters.persist_failures);
        }
    }
}

impl Drop for DurableCut {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Service loop: runs until stop. Each turn parks on the control wake until a
/// waiter nudged this owner, then completes one sync request, which the owner
/// answers when its round ends. The stop wake (second part of `stop`) ends a
/// parked request at once; that exit takes no failed-poll path and advances
/// nothing. A route that cannot wait without spinning
/// (`TcpError::is_wait_unavailable`) fails the cut, as a stopped owner does:
/// reconnecting would repeat the owner's Status without fixing the route, and
/// this owner's writes could then never be certified.
fn poll_owner(
    owner: usize,
    target: &PollTarget,
    client: Client,
    shared: &Shared,
    (control, wake): (&mpsc::Receiver<()>, &Arc<WakeFd>),
) {
    let epoch = shared.epoch;
    let Some(state) = shared.owners.get(owner) else {
        return;
    };
    // Both classes end this poller and fail the cut: the owner's workers will
    // never answer again, or no later poll can wait for them.
    let terminal = |error: &TcpError| error.is_owner_failed() || error.is_wait_unavailable();
    let fail = |error: &TcpError| {
        Shared::bump(&shared.counters.poll_failures);
        shared.fail_cut(format!(
            "owner partition {} stopped: {error}",
            target.partition
        ));
    };
    let mut client = Some(client);
    let mut generation = 0;
    loop {
        if shared.stopping() {
            return;
        }
        // Acquire pairs with the waiter's swap. A nudge that races this load
        // left a wake in the control channel; the waiter's renudge is the
        // backstop for one dropped on a full channel.
        if !state.nudge.load(Ordering::Acquire) {
            state.hooks.parking();
            let stopped = shared.park(control, None);
            state.hooks.parked();
            if stopped {
                return;
            }
            continue;
        }
        if client.is_none() {
            match (target.connect)(wake.clone()) {
                Ok(connection) => client = Some(connection),
                Err(error) if terminal(&error) => {
                    fail(&error);
                    return;
                }
                Err(_) => {
                    Shared::bump(&shared.counters.poll_failures);
                    if shared.park(control, Some(RETRY)) {
                        return;
                    }
                    continue;
                }
            }
        }
        let Some(connection) = client.as_mut() else {
            continue;
        };
        // AcqRel: consume the request exactly once.
        state.nudge.swap(false, Ordering::AcqRel);
        let polled =
            connection.durable_progress(epoch, epoch, generation, DURABLE_PROGRESS_MAX_WAIT, true);
        let polled = state.hooks.polled(polled);
        let report = match polled {
            Ok(report) => Some(report).filter(|report| valid_report(report, epoch)),
            // The stop wake ended the wait; not a failed poll.
            Err(_) if shared.stopping() => return,
            // Fail the cut now instead of retrying to the waiter's timeout.
            Err(error) if terminal(&error) => {
                fail(&error);
                return;
            }
            Err(_) => None,
        };
        let Some(report) = report else {
            client = None;
            generation = 0;
            state.nudge.store(true, Ordering::Release);
            Shared::bump(&shared.counters.poll_failures);
            if shared.park(control, Some(RETRY)) {
                return;
            }
            continue;
        };
        generation = report.generation;
        let synced_next = report
            .synced
            .map_or(0, |version| version.sequence.saturating_add(1));
        // Release, before `synced`: a reader that saw a cut built on this
        // report also sees the end.
        state
            .synced_end
            .fetch_max(report.synced_end, Ordering::Release);
        // Release: the waiters' and the actor's reads.
        state.synced.fetch_max(synced_next, Ordering::Release);
        Shared::bump(&shared.counters.reports);
        shared.wake_actor();
    }
}

fn valid_report(report: &DurableProgressReport, epoch: u64) -> bool {
    report.epoch == epoch
        && report.authority_epoch == epoch
        && report.synced.is_none_or(|version| version.epoch == epoch)
}

/// Service loop: one evaluation per batch of wakes, until stop.
fn run_actor(shared: &Shared, mut tracker: Tracker) {
    let mut persisted = 0u64;
    let mut receipted = vec![0u64; shared.owners.len()];
    loop {
        let stopping = {
            let mut events = shared.events.lock();
            while !events.pending && !events.stop {
                shared.events_cv.wait(&mut events);
            }
            events.pending = false;
            events.stop
        };
        for (owner, state) in shared.owners.iter().enumerate() {
            // Acquire pairs with the poller's Release of its report.
            tracker.report(owner, state.synced.load(Ordering::Acquire));
        }
        // Floor first, then receipts: see `DurableCut::published`.
        let published = shared.published.load(Ordering::SeqCst);
        for (slot, state) in receipted.iter_mut().zip(shared.owners.iter()) {
            *slot = state.receipted.load(Ordering::Acquire);
        }
        let target = tracker.evaluate(published, &receipted);
        if target > persisted {
            persisted = target;
            // Consistent prefix for `wait_through`. Every batch below it is
            // owner-synced and published; monotone, and Release pairs with the
            // Acquire load in `wait_through` and `covered_next`.
            shared.consistent.store(persisted, Ordering::Release);
            // Wake `wait_through` callers: the store above happens before the
            // lock is taken, so a waiter that checked the cut under the lock
            // either saw it or is parked when this notify runs.
            drop(shared.advanced.lock());
            shared.advanced_cv.notify_all();
            Shared::bump(&shared.counters.persists);
        }
        if stopping {
            return;
        }
    }
}

mod hooks;
#[cfg(test)]
pub(super) use hooks::truncation_count_for_test;
mod record;
mod recovery;

#[cfg(test)]
pub(super) use record::RECORD;
pub(super) use record::{
    CutRecord, clear_confirmed_mark, confirmed_mark, mark_confirmed, reject_commit_ledgers,
};
use record::{EpochCut, FORMAT};
pub use recovery::{RecoveredCut, RecoveryReason};
pub(super) use recovery::{RecoveryPlan, RecoveryResult};

#[cfg(test)]
mod tests;
