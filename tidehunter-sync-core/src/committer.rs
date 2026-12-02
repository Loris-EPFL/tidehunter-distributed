//! Bounded group-commit coordination.
//!
//! At the synchronous tier a commit record may not be acknowledged before its
//! batch is on the device. Doing that sync on the owner worker serialises every
//! write behind a local `fdatasync`, so one committer thread per stream owns the
//! ordering instead:
//!
//! * the worker hands a record to the bounded [`COMMIT_QUEUE_CAPACITY`] channel
//!   (`try_send`, so it can never block in an I/O wait) and stops releasing
//!   above the last synced record;
//! * the committer drains everything pending, runs ONE flush for the whole
//!   batch (the caller's I/O: append, sync, compaction), then publishes the
//!   last synced record and wakes the worker;
//! * the release gate advances only from the published record, so the ordering
//!   stays absolute: data durable -> record durable -> ack.
//!
//! This module is the synchronisation half only: it owns the channel, the
//! batch loop, the per-epoch last-synced map, the sticky failure and the
//! bounded shutdown. The flush is a caller closure, so the coordination can be
//! modelled without a file. The caller keeps the OS resources (its ledger and
//! its completion descriptor).
//!
//! A full queue is ordinary backpressure: the caller keeps the frame
//! unreleased and retries on a later pass, because it only advances its
//! hand-off end on `Ok`. Shutdown closes the channel, drains the pending batch,
//! flushes it, and joins the thread with a bounded wait. A flush error marks
//! the stream failed and stops the committer: nothing above the last published
//! record may be acknowledged.

use crate::sync::{
    Arc, AtomicBool, AtomicU64, JoinHandle, Mutex, Ordering, PoisonError, Receiver, SyncSender,
    TrySendError, spawn_named, sync_channel,
};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// Records in flight between the worker and the committer. A peak release
/// burst is one window of frames plus one extent switch, and the worker keeps
/// an unreleased frame in its flight deque when this is full, so 64 records
/// (~6 KiB including per-record state) is far above any admissible window and
/// still a fixed memory bound.
pub const COMMIT_QUEUE_CAPACITY: usize = 64;
/// How long shutdown waits for the committer to drain and flush. A device that
/// holds the sync past this is a failure the worker must fail-stop on, not a
/// reason to hang teardown.
pub const COMMIT_SHUTDOWN_WAIT: Duration = Duration::from_secs(5);
/// Spin before the blocking receive. A record handed off while the previous
/// batch is being published is cheaper to pick up by a bounded poll than by a
/// park/wake round trip. The spin is time-bounded and does not change which
/// records are batched or how many flushes a frame costs; an idle committer
/// falls through and parks.
const COMMIT_PREPARK_SPIN: Duration = Duration::from_micros(1);
/// Name of the OS thread the coordination spawns.
const COMMIT_THREAD_NAME: &str = "value-commit";
/// Sticky failure left by a shutdown that could not join within its wait.
const SHUTDOWN_TIMEOUT: &str =
    "commit committer did not finish its final sync within the shutdown wait";

/// One record the coordination can order. The epoch keys the last-synced map:
/// the worker applies a record only to the extent whose token it names, so a
/// record of another epoch must not advance this one.
pub trait CommitItem: Copy {
    /// The epoch (extent generation) this record commits.
    fn epoch(&self) -> u64;
}

/// State the worker reads. `synced` is the last record whose flush covered its
/// bytes; `failed` is sticky and names the failure.
///
/// The counters in the lower half are observation and fault-injection words.
/// They are always compiled (the engine's tests reach them through this crate,
/// which it links without `cfg(test)`), and they are inert in production: every
/// one is zero or false, so the committer reads one relaxed word per batch and
/// takes its normal path.
pub struct Shared<R> {
    /// The last flushed record per epoch.
    synced: Mutex<BTreeMap<u64, R>>,
    /// Sticky failure flag. Release pairs with the Acquire in [`Self::failure`].
    failed: AtomicBool,
    /// The failure message, published before `failed`.
    error: Mutex<Option<String>>,
    /// Batched flushes performed (tests assert coalescing).
    syncs: AtomicU64,
    /// Test-only delay before a batch is drained, to force several records into
    /// one batch and to hold an ack behind the flush.
    delay_sync_micros: AtomicU64,
    /// Test-only flush failure.
    fail_sync: AtomicBool,
    /// Test-only count of records received (a successor install is visible here
    /// even when its non-advancing record is refused by the ledger).
    records: AtomicU64,
    /// Test-only count of records found by the pre-park spin.
    spin_hits: AtomicU64,
    /// Test-only count of blocking receives (a real park attempt).
    parks: AtomicU64,
    /// Test-only replacement for [`COMMIT_PREPARK_SPIN`]; zero keeps the
    /// production bound.
    spin_micros: AtomicU64,
    /// Test-only switch that removes the spin budget entirely, for models that
    /// must not read a wall clock.
    spin_disabled: AtomicBool,
    /// Test-only hold before the committer reports shutdown done, to force the
    /// bounded-wait timeout.
    hold_shutdown_millis: AtomicU64,
    /// Test-only replacement for [`COMMIT_SHUTDOWN_WAIT`]; zero keeps the
    /// production bound.
    shutdown_wait_millis: AtomicU64,
}

impl<R> Shared<R> {
    /// Empty coordination state. Kept behind an [`Arc`] by [`GroupCommit`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The last flushed record of `epoch`.
    #[must_use]
    pub fn synced(&self, epoch: u64) -> Option<R>
    where
        R: Copy,
    {
        lock(&self.synced).get(&epoch).copied()
    }

    /// The sticky flush failure, when the committer failed. A failed committer
    /// is fatal for the stream: nothing above the last published record may be
    /// acknowledged.
    #[must_use]
    pub fn failure(&self) -> Option<String> {
        // Acquire pairs with the committer's Release store: the message is
        // published before the flag.
        if self.failed.load(Ordering::Acquire) {
            lock(&self.error).clone()
        } else {
            None
        }
    }

    /// Batched flushes performed.
    #[must_use]
    pub fn syncs(&self) -> u64 {
        self.syncs.load(Ordering::Relaxed)
    }

    /// Test hook: hold each batch before it is drained, so records coalesce.
    pub fn delay_sync(&self, micros: u64) {
        self.delay_sync_micros.store(micros, Ordering::Relaxed);
    }

    /// Test hook: fail the next batch before its flush runs.
    pub fn fail_sync(&self) {
        self.fail_sync.store(true, Ordering::Relaxed);
    }

    /// Records the committer received, batched or not.
    #[must_use]
    pub fn records(&self) -> u64 {
        self.records.load(Ordering::Relaxed)
    }

    /// Records found by the pre-park spin.
    #[must_use]
    pub fn spin_hits(&self) -> u64 {
        self.spin_hits.load(Ordering::Relaxed)
    }

    /// Blocking receives (park attempts) performed.
    #[must_use]
    pub fn parks(&self) -> u64 {
        self.parks.load(Ordering::Relaxed)
    }

    /// Test hook: replace the pre-park spin budget; zero keeps production.
    pub fn set_spin(&self, micros: u64) {
        self.spin_micros.store(micros, Ordering::Relaxed);
    }

    /// Model hook: remove the pre-park spin so the batch loop reads no clock.
    pub fn disable_spin(&self) {
        self.spin_disabled.store(true, Ordering::Relaxed);
    }

    /// Test hook: hold the committer's shutdown completion.
    pub fn hold_shutdown(&self, millis: u64) {
        self.hold_shutdown_millis.store(millis, Ordering::Relaxed);
    }

    /// Test hook: replace the bounded shutdown wait; zero keeps production.
    pub fn set_shutdown_wait(&self, millis: u64) {
        self.shutdown_wait_millis.store(millis, Ordering::Relaxed);
    }

    /// The bounded shutdown wait the committer observes.
    #[must_use]
    pub fn shutdown_wait(&self) -> u64 {
        self.shutdown_wait_millis.load(Ordering::Relaxed)
    }

    /// Install the last record of a flushed batch. Called by the committer only
    /// after the flush returned `Ok`, so a visible entry always means its bytes
    /// are durable.
    fn publish(&self, record: R)
    where
        R: CommitItem,
    {
        lock(&self.synced).insert(record.epoch(), record);
    }

    /// Set the sticky failure. The message is stored under its lock before the
    /// Release flag, so a reader that observes the flag observes the message.
    fn mark_failed(&self, message: String) {
        *lock(&self.error) = Some(message);
        self.failed.store(true, Ordering::Release);
    }

    /// The spin budget for one pre-park attempt.
    fn spin_budget(&self) -> Duration {
        if self.spin_disabled.load(Ordering::Relaxed) {
            return Duration::ZERO;
        }
        let micros = self.spin_micros.load(Ordering::Relaxed);
        if micros == 0 {
            COMMIT_PREPARK_SPIN
        } else {
            Duration::from_micros(micros)
        }
    }

    /// The bounded shutdown wait in use.
    fn shutdown_budget(&self) -> Duration {
        let millis = self.shutdown_wait_millis.load(Ordering::Relaxed);
        if millis == 0 {
            COMMIT_SHUTDOWN_WAIT
        } else {
            Duration::from_millis(millis)
        }
    }
}

impl<R> Default for Shared<R> {
    fn default() -> Self {
        Self {
            synced: Mutex::new(BTreeMap::new()),
            failed: AtomicBool::new(false),
            error: Mutex::new(None),
            syncs: AtomicU64::new(0),
            delay_sync_micros: AtomicU64::new(0),
            fail_sync: AtomicBool::new(false),
            records: AtomicU64::new(0),
            spin_hits: AtomicU64::new(0),
            parks: AtomicU64::new(0),
            spin_micros: AtomicU64::new(0),
            spin_disabled: AtomicBool::new(false),
            hold_shutdown_millis: AtomicU64::new(0),
            shutdown_wait_millis: AtomicU64::new(0),
        }
    }
}

/// A poisoned state lock is recovered: a panic on the committer path must not
/// wedge the worker's read of the last synced record.
fn lock<T>(mutex: &Mutex<T>) -> crate::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The worker's handle to one stream's committer. Dropping it shuts the
/// committer down; `shutdown` is idempotent and bounded.
pub struct GroupCommit<R> {
    jobs: Option<SyncSender<R>>,
    shared: Arc<Shared<R>>,
    done: Option<Receiver<()>>,
    join: Option<JoinHandle<()>>,
}

impl<R> GroupCommit<R> {
    /// Move `flush` to a committer thread. `notify` runs after every published
    /// batch and after a failure, on the committer thread.
    ///
    /// `flush` runs once per drained batch and must return when the batch (and
    /// any earlier record) is on the device; the coordination publishes the
    /// last record only after `flush` returns `Ok`.
    ///
    /// # Errors
    ///
    /// Returns the OS error when the committer thread cannot be spawned. No
    /// state is published in that case.
    pub fn start<F, N>(shared: Arc<Shared<R>>, mut flush: F, notify: N) -> std::io::Result<Self>
    where
        R: CommitItem + Send + 'static,
        F: FnMut(&[R]) -> Result<(), String> + Send + 'static,
        N: Fn() + Send + 'static,
    {
        let (jobs, receiver) = sync_channel(COMMIT_QUEUE_CAPACITY);
        let (done, done_rx) = sync_channel(1);
        let thread_shared = Arc::clone(&shared);
        let join = spawn_named(COMMIT_THREAD_NAME, move || {
            run(&mut flush, &receiver, &thread_shared, &notify, &done);
        })?;
        Ok(Self {
            jobs: Some(jobs),
            shared,
            done: Some(done_rx),
            join: Some(join),
        })
    }

    /// Hand one record to the committer. `Full` is ordinary backpressure: the
    /// caller keeps the frame unreleased and retries on a later pass. The
    /// record is not lost, because the caller only advances its hand-off end
    /// on `Ok`.
    ///
    /// # Errors
    ///
    /// [`TrySendError::Full`] returns the record when the bounded queue is
    /// full; [`TrySendError::Disconnected`] returns it after shutdown began.
    pub fn try_commit(&self, record: R) -> Result<(), TrySendError<R>> {
        match self.jobs.as_ref() {
            Some(jobs) => jobs.try_send(record),
            // The job channel is owned until shutdown; a missing sender means
            // shutdown began, which the failure path reports.
            None => Err(TrySendError::Disconnected(record)),
        }
    }

    /// The shared state the worker reads.
    #[must_use]
    pub fn shared(&self) -> &Arc<Shared<R>> {
        &self.shared
    }

    /// Drain the pending batch, flush it, join with a bounded wait. A timeout
    /// or a join error leaves the stream marked failed: the worker must not
    /// acknowledge past the last published record.
    pub fn shutdown(&mut self) {
        let Some(jobs) = self.jobs.take() else {
            return;
        };
        drop(jobs);
        let Some(done) = self.done.take() else {
            return;
        };
        let drained = done.recv_timeout(self.shared.shutdown_budget()).is_ok();
        if !drained {
            self.shared.mark_failed(SHUTDOWN_TIMEOUT.to_owned());
        }
        if let Some(join) = self.join.take() {
            // A drained channel means the thread has published and is exiting;
            // a timed-out one is not joined, so teardown stays bounded.
            if drained {
                let _ = join.join();
            } else {
                drop(join);
            }
        }
    }
}

impl<R> Drop for GroupCommit<R> {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// The committer loop: one pre-park spin, one blocking receive, one bounded
/// drain, one flush, one publish.
fn run<R, F, N>(
    flush: &mut F,
    jobs: &Receiver<R>,
    shared: &Shared<R>,
    notify: &N,
    done: &SyncSender<()>,
) where
    R: CommitItem,
    F: FnMut(&[R]) -> Result<(), String>,
    N: Fn(),
{
    let mut batch: Vec<R> = Vec::with_capacity(COMMIT_QUEUE_CAPACITY);
    loop {
        let spin = shared.spin_budget();
        let started = Instant::now();
        let mut picked = None;
        while started.elapsed() < spin {
            match jobs.try_recv() {
                Ok(record) => {
                    picked = Some(record);
                    break;
                }
                Err(_) => std::hint::spin_loop(),
            }
        }
        let record = if let Some(record) = picked {
            shared.spin_hits.fetch_add(1, Ordering::Relaxed);
            record
        } else {
            // A closed channel with an empty queue is the drain point.
            shared.parks.fetch_add(1, Ordering::Relaxed);
            match jobs.recv() {
                Ok(record) => record,
                Err(_) => break,
            }
        };
        batch.push(record);
        let delay = shared.delay_sync_micros.load(Ordering::Relaxed);
        if delay != 0 {
            std::thread::sleep(Duration::from_micros(delay));
        }
        while batch.len() < COMMIT_QUEUE_CAPACITY {
            match jobs.try_recv() {
                Ok(record) => batch.push(record),
                Err(_) => break,
            }
        }
        let result = if shared.fail_sync.load(Ordering::Relaxed) {
            Err("injected commit sync failure".to_owned())
        } else {
            flush(&batch)
        };
        shared
            .records
            .fetch_add(batch.len() as u64, Ordering::Relaxed);
        match result {
            Ok(()) => {
                shared.syncs.fetch_add(1, Ordering::Relaxed);
                if let Some(last) = batch.last() {
                    shared.publish(*last);
                }
                notify();
            }
            Err(error) => {
                shared.mark_failed(error);
                notify();
                break;
            }
        }
        batch.clear();
    }
    let hold = shared.hold_shutdown_millis.load(Ordering::Relaxed);
    if hold != 0 {
        std::thread::sleep(Duration::from_millis(hold));
    }
    let _ = done.send(());
}

#[cfg(all(test, feature = "shuttle"))]
mod model_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
