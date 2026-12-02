//! Off-worker group commit for the synchronous witness ledger.
//!
//! At the synchronous tier a witness epoch may not be acknowledged before the
//! record covering it is on the device. Doing that `fdatasync` on the owner
//! worker serialises every write behind a local fsync, so one committer thread
//! per owner stream owns the ledger instead:
//!
//! * the worker appends nothing; it hands a [`CommitRecord`] to the bounded
//!   [`COMMIT_QUEUE_CAPACITY`] channel (`try_send`, so it can never block in
//!   an I/O wait) and stops releasing above the last synced record;
//! * the committer drains everything pending, appends each record with one
//!   positioned write, performs ONE `fdatasync` for the whole batch, compacts
//!   when the record budget is due (also off the worker), then publishes the
//!   last synced record and wakes the worker's existing bounded wait;
//! * the release gate advances only from the published record, so the
//!   ordering stays absolute: data CQE durable -> record durable -> ack.
//!
//! One committer per owner stream, not per coordinator: each ledger file is
//! written by exactly one stream and each sync is per file, so a shared
//! committer would add cross-stream coordination without amortising any
//! syscall. The channel carries at most [`COMMIT_QUEUE_CAPACITY`] records (a
//! full queue means the worker keeps its frames unreleased and retries on the
//! next pass — the existing write window is the backpressure). Shutdown closes
//! the channel, drains the pending batch, syncs it, and joins the thread with
//! a bounded wait; a sync error marks the stream failed and stops the
//! committer, and the worker fail-stops without acknowledging anything.

use super::commit::CommitLedger;
use super::commit::CommitRecord;
use std::os::fd::RawFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError};

/// Records in flight between the worker and the committer. A peak release
/// burst is one window of frames plus one extent switch, and the worker keeps
/// an unreleased frame in its flight deque when this is full, so 64 records
/// (~6 KiB including per-record state) is far above any admissible window and
/// still a fixed memory bound.
pub(crate) const COMMIT_QUEUE_CAPACITY: usize = 64;
/// How long shutdown waits for the committer to drain and sync. A device that
/// holds the sync past this is a failure the worker must fail-stop on, not a
/// reason to hang teardown.
pub(crate) const COMMIT_SHUTDOWN_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
/// Spin before the blocking receive. `std::sync::mpsc` parks and wakes in about
/// 4 us, so a record handed off while the previous batch is being published is
/// cheaper to pick up by a bounded poll than by a park/wake round trip. The
/// spin is time-bounded and does not change which records are batched or how
/// many syncs a frame costs; an idle committer falls through and parks.
const COMMIT_PREPARK_SPIN: std::time::Duration = std::time::Duration::from_micros(1);

/// State the worker reads. `synced` is the last record whose bytes are on the
/// device; `failed` is sticky and names the sync error.
pub(crate) struct Shared {
    /// Number of batched syncs performed (tests assert coalescing).
    #[cfg(test)]
    syncs: std::sync::atomic::AtomicU64,
    /// Test-only delay before a batch is drained, to force several records into
    /// one batch and to hold an ack behind the sync.
    #[cfg(test)]
    delay_sync: std::sync::atomic::AtomicU64,
    /// Test-only sync failure.
    #[cfg(test)]
    fail_sync: std::sync::atomic::AtomicBool,
    /// Test-only count of records received (a successor install is visible here
    /// even when its non-advancing record is refused by the ledger).
    #[cfg(test)]
    records: std::sync::atomic::AtomicU64,
    /// Test-only count of records found by the pre-park spin.
    #[cfg(test)]
    spin_hits: std::sync::atomic::AtomicU64,
    /// Test-only count of blocking receives (a real park attempt).
    #[cfg(test)]
    parks: std::sync::atomic::AtomicU64,
    /// Test-only replacement for [`COMMIT_PREPARK_SPIN`]; zero keeps the
    /// production bound.
    #[cfg(test)]
    spin_micros: std::sync::atomic::AtomicU64,
    /// Test-only hold before the committer reports shutdown done, to force the
    /// bounded-wait timeout.
    #[cfg(test)]
    hold_shutdown_ms: std::sync::atomic::AtomicU64,
    /// Test-only replacement for [`COMMIT_SHUTDOWN_WAIT`]; zero keeps the
    /// production bound.
    #[cfg(test)]
    shutdown_wait_ms: std::sync::atomic::AtomicU64,
    /// The last durably synced record per epoch. Kept per epoch because the
    /// worker applies a record only to the extent whose token it names.
    synced: parking_lot::Mutex<std::collections::BTreeMap<u64, CommitRecord>>,
    failed: AtomicBool,
    error: parking_lot::Mutex<Option<String>>,
}

impl Shared {
    fn new() -> Self {
        Self {
            #[cfg(test)]
            syncs: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            delay_sync: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            fail_sync: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            records: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            spin_hits: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            parks: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            spin_micros: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            hold_shutdown_ms: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            shutdown_wait_ms: std::sync::atomic::AtomicU64::new(0),
            synced: parking_lot::Mutex::new(std::collections::BTreeMap::new()),
            failed: AtomicBool::new(false),
            error: parking_lot::Mutex::new(None),
        }
    }

    /// The last durably synced record of `epoch`.
    pub(crate) fn synced(&self, epoch: u64) -> Option<CommitRecord> {
        self.synced.lock().get(&epoch).copied()
    }

    #[cfg(test)]
    pub(crate) fn syncs(&self) -> u64 {
        self.syncs.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn delay_sync(&self, micros: u64) {
        self.delay_sync.store(micros, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn fail_sync(&self) {
        self.fail_sync.store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn records(&self) -> u64 {
        self.records.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn spin_hits(&self) -> u64 {
        self.spin_hits.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn parks(&self) -> u64 {
        self.parks.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn set_spin(&self, micros: u64) {
        self.spin_micros.store(micros, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn hold_shutdown(&self, millis: u64) {
        self.hold_shutdown_ms.store(millis, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn set_shutdown_wait(&self, millis: u64) {
        self.shutdown_wait_ms.store(millis, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn shutdown_wait(&self) -> u64 {
        self.shutdown_wait_ms.load(Ordering::Relaxed)
    }

    /// The sticky sync error, when the committer failed. A failed committer is
    /// fatal for the stream: nothing above the last published record may be
    /// acknowledged.
    pub(crate) fn failure(&self) -> Option<String> {
        // Acquire pairs with the committer's Release store: the message is
        // published before the flag.
        if self.failed.load(Ordering::Acquire) {
            self.error.lock().clone()
        } else {
            None
        }
    }
}

/// The worker's handle to one stream's committer. Dropping it shuts the
/// committer down; `shutdown` is idempotent and bounded.
pub(crate) struct CommitCommitter {
    jobs: Option<SyncSender<CommitRecord>>,
    shared: Arc<Shared>,
    done: Option<Receiver<()>>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl CommitCommitter {
    /// Move `ledger` to a committer thread. `wake` is the worker's registered
    /// completion eventfd, duplicated so the committer owns its write end; a
    /// missing wake only costs the worker's 1 ms wait clamp.
    pub(crate) fn start(mut ledger: CommitLedger, wake: Option<RawFd>) -> std::io::Result<Self> {
        let (jobs, receiver) = std::sync::mpsc::sync_channel(COMMIT_QUEUE_CAPACITY);
        let (done, done_rx) = std::sync::mpsc::channel();
        let shared = Arc::new(Shared::new());
        let thread_shared = Arc::clone(&shared);
        let owned_wake = wake.and_then(|fd| {
            // SAFETY: dup reads one valid descriptor number and returns a new
            // owned descriptor or -1; it touches no memory.
            let duplicated = unsafe { libc::dup(fd) };
            (duplicated >= 0).then_some(duplicated)
        });
        let join = std::thread::Builder::new()
            .name("value-commit".into())
            .spawn(move || run(&mut ledger, receiver, thread_shared, owned_wake, done))?;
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
    pub(crate) fn try_commit(
        &self,
        record: CommitRecord,
    ) -> Result<(), TrySendError<CommitRecord>> {
        match self.jobs.as_ref() {
            Some(jobs) => jobs.try_send(record),
            // The job channel is owned until shutdown; a missing sender means
            // shutdown began, which the failure path reports.
            None => Err(TrySendError::Disconnected(record)),
        }
    }

    pub(crate) fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    /// Drain the pending batch, sync it, join with a bounded wait. A timeout
    /// or a join error leaves the stream marked failed: the worker must not
    /// acknowledge past the last published record.
    pub(crate) fn shutdown(&mut self) {
        let Some(jobs) = self.jobs.take() else {
            return;
        };
        drop(jobs);
        let Some(done) = self.done.take() else {
            return;
        };
        #[cfg(test)]
        let wait = {
            let millis = self.shared.shutdown_wait();
            if millis == 0 {
                COMMIT_SHUTDOWN_WAIT
            } else {
                std::time::Duration::from_millis(millis)
            }
        };
        #[cfg(not(test))]
        let wait = COMMIT_SHUTDOWN_WAIT;
        let drained = done.recv_timeout(wait).is_ok();
        if !drained {
            mark_failed(
                &self.shared,
                "commit committer did not finish its final sync within the shutdown wait"
                    .to_string(),
            );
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

impl Drop for CommitCommitter {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn run(
    ledger: &mut CommitLedger,
    jobs: Receiver<CommitRecord>,
    shared: Arc<Shared>,
    wake: Option<RawFd>,
    done: std::sync::mpsc::Sender<()>,
) {
    let mut batch: Vec<CommitRecord> = Vec::with_capacity(COMMIT_QUEUE_CAPACITY);
    loop {
        #[cfg(test)]
        let spin = {
            let micros = shared.spin_micros.load(Ordering::Relaxed);
            if micros == 0 {
                COMMIT_PREPARK_SPIN
            } else {
                std::time::Duration::from_micros(micros)
            }
        };
        #[cfg(not(test))]
        let spin = COMMIT_PREPARK_SPIN;
        let started = std::time::Instant::now();
        let mut spun = None;
        while started.elapsed() < spin {
            match jobs.try_recv() {
                Ok(record) => {
                    spun = Some(record);
                    break;
                }
                Err(_) => std::hint::spin_loop(),
            }
        }
        let record = match spun {
            Some(record) => {
                #[cfg(test)]
                shared.spin_hits.fetch_add(1, Ordering::Relaxed);
                record
            }
            None => {
                // A closed channel with an empty queue is the drain point.
                #[cfg(test)]
                shared.parks.fetch_add(1, Ordering::Relaxed);
                match jobs.recv() {
                    Ok(record) => record,
                    Err(_) => break,
                }
            }
        };
        batch.push(record);
        #[cfg(test)]
        {
            let delay = shared.delay_sync.load(Ordering::Relaxed);
            if delay != 0 {
                std::thread::sleep(std::time::Duration::from_micros(delay));
            }
        }
        while batch.len() < COMMIT_QUEUE_CAPACITY {
            match jobs.try_recv() {
                Ok(record) => batch.push(record),
                Err(_) => break,
            }
        }
        let result = (|| {
            for record in &batch {
                ledger.append(*record)?;
            }
            // One sync covers every record of this batch, and any record a
            // later batch appends (the sync is a barrier over the file, not
            // over the batch).
            #[cfg(test)]
            if shared.fail_sync.load(Ordering::Relaxed) {
                return Err(std::io::Error::other("injected commit sync failure"));
            }
            ledger.sync()?;
            #[cfg(test)]
            shared.syncs.fetch_add(1, Ordering::Relaxed);
            ledger.compact_if_due(true)?;
            Ok::<(), std::io::Error>(())
        })();
        #[cfg(test)]
        shared
            .records
            .fetch_add(batch.len() as u64, Ordering::Relaxed);
        match result {
            Ok(()) => {
                if let Some(&last) = batch.last() {
                    shared.synced.lock().insert(last.epoch, last);
                }
                notify(wake);
            }
            Err(error) => {
                mark_failed(&shared, error.to_string());
                notify(wake);
                break;
            }
        }
        batch.clear();
    }
    #[cfg(test)]
    {
        // A test may hold the completion of a torn-down committer to force the
        // bounded shutdown wait. The thread still finishes and exits.
        let hold = shared.hold_shutdown_ms.load(Ordering::Relaxed);
        if hold != 0 {
            std::thread::sleep(std::time::Duration::from_millis(hold));
        }
    }
    if let Some(fd) = wake {
        // SAFETY: fd is the duplicate this thread owns and closes exactly once.
        unsafe {
            libc::close(fd);
        }
    }
    let _ = done.send(());
}

fn mark_failed(shared: &Shared, message: String) {
    *shared.error.lock() = Some(message);
    // Release: the message must be visible before the flag a worker reads.
    shared.failed.store(true, Ordering::Release);
}

fn notify(wake: Option<RawFd>) {
    let Some(fd) = wake else {
        return;
    };
    let value = 1u64.to_ne_bytes();
    // SAFETY: fd is the duplicated eventfd this committer owns, and value is
    // readable for eight bytes for the duration of the call.
    unsafe {
        let _ = libc::write(fd, value.as_ptr().cast(), value.len());
    }
}
