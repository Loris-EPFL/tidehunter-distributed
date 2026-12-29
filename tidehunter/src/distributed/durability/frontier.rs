//! Owner-side append frontier and group-commit syncer.
//!
//! One [`Frontier`] tracks one owner WAL. It mirrors the native Tidehunter WAL
//! tracker: writers finish in any order, and the *appended frontier* is the
//! highest WAL offset below which every position is complete. One [`Syncer`] thread
//! per owner WAL fsyncs up to the current appended frontier in a single call and then
//! publishes the *synced frontier*. A write confirmation does not wait here: it
//! is the completion of the write itself, without fsync.
//!
//! Positions are WAL byte offsets and frontiers are exclusive ends. The owner
//! serializes its appends, so every publish extends the appended frontier: no
//! completion waits for an earlier one.
//!
//! # Concurrency
//!
//! * One `parking_lot::Mutex<State>` per frontier (one per owner WAL, so the lock is
//!   sharded by owner). Critical sections hold no I/O, no callbacks and no allocation.
//!   Lock order: this is the only lock in the module; the sync callback runs with it
//!   released.
//! * Readers of the frontiers use two atomics and never take the lock. Both are stored
//!   with `Release` while the lock is held and read with `Acquire`: a reader that sees
//!   `synced() >= x` also sees everything the syncer did before publishing, including the
//!   fsync that made `x` durable.
//! * Waiters block on condition variables. No per-request queue exists. The number of
//!   waiters is bounded by the number of caller threads.
//!
//! # Failure
//!
//! A failed fsync is sticky (an fsync error can drop dirty pages, so a retry could report
//! success for lost data). The frontier fails, every waiter gets [`FrontierError::Failed`],
//! and the synced frontier never advances again. The owner must reopen and recover.

mod flush;
mod hooks;
mod syncer;
#[cfg(test)]
mod tests;

pub use flush::{FlushTarget, flush_all};
pub use syncer::Syncer;

use parking_lot::{Condvar, Mutex};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FrontierError {
    /// The fsync failed, the syncer panicked, or the owner called [`Frontier::fail`].
    Failed,
    /// The deadline passed before the condition held. The condition may still become true.
    Timeout,
    /// The frontier or its syncer stopped; the condition can no longer become true.
    Stopped,
    /// A published end is not above the appended frontier.
    Behind,
    /// Zero `fragment_bytes`.
    InvalidConfig,
}

impl std::fmt::Display for FrontierError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Failed => "durability frontier failed",
            Self::Timeout => "durability wait timed out",
            Self::Stopped => "durability frontier stopped",
            Self::Behind => "published end is not above the appended frontier",
            Self::InvalidConfig => "invalid durability frontier configuration",
        })
    }
}

impl std::error::Error for FrontierError {}

struct State {
    appended_end: u64,
    synced_end: u64,
    /// Highest position a waiter needs synced. The syncer syncs without waiting for the
    /// cadence while `demand_end > synced_end`.
    demand_end: u64,
    /// A nudge barrier demand is queued: the syncer's next round runs its barrier
    /// policy even when nothing is appended above the synced frontier, because the
    /// round may only install a lagging root. Consumed by
    /// [`Frontier::take_barrier_demand`] in the round that serves it.
    barrier_demand: bool,
    /// Count of barrier demands raised since the frontier was created. A round
    /// that consumes the demand serves every raise up to the count it reads at
    /// consume time: its adoption runs after the consume, so it covers every
    /// byte written before any raise it serves.
    barrier_raises: u64,
    /// High-water of barrier raise epochs a completed round has served. A parked
    /// nudge waits for this to reach the epoch its own raise read.
    barriers_served: u64,
    stopping: bool,
    syncer_running: bool,
    syncer_exited: bool,
    failure: Option<String>,
    hooks: hooks::Counts,
}

/// See the module documentation.
pub struct Frontier {
    fragment_bytes: u64,
    /// Mirror of `State::appended_end`; `Release` store under the lock, `Acquire` load.
    appended: AtomicU64,
    /// Mirror of `State::synced_end`; same ordering.
    synced: AtomicU64,
    state: Mutex<State>,
    /// Notified when the synced frontier advances, on syncer exit and on failure.
    synced_cv: Condvar,
    /// Wakes the single syncer: an append finished a fragment, demand rose, stop, or failure.
    syncer_cv: Condvar,
    hooks: hooks::Signal,
}

impl Frontier {
    /// The frontier of an owner WAL whose durable end is `start` and whose fragment
    /// size is `fragment_bytes`. Both frontiers start at `start`.
    ///
    /// Without a waiter the syncer runs as native Tidehunter: it syncs when the
    /// appended frontier crosses a fragment boundary (a finalized WAL map). This is a
    /// sync trigger, not a lag bound: a stalled or slow fsync cannot be interrupted,
    /// and writes accumulate meanwhile without backpressure. Waiters (explicit flush,
    /// checkpoint capture) and a queued nudge barrier demand
    /// ([`Frontier::request_barrier_sync`]) always trigger an immediate sync in
    /// addition.
    pub fn new(start: u64, fragment_bytes: u64) -> Result<Arc<Self>, FrontierError> {
        if fragment_bytes == 0 {
            return Err(FrontierError::InvalidConfig);
        }
        Ok(Arc::new(Self {
            fragment_bytes,
            appended: AtomicU64::new(start),
            synced: AtomicU64::new(start),
            state: Mutex::new(State {
                appended_end: start,
                synced_end: start,
                demand_end: start,
                barrier_demand: false,
                barrier_raises: 0,
                barriers_served: 0,
                stopping: false,
                syncer_running: false,
                syncer_exited: false,
                failure: None,
                hooks: Default::default(),
            }),
            synced_cv: Condvar::new(),
            syncer_cv: Condvar::new(),
            hooks: Default::default(),
        }))
    }

    /// Highest position below which every position is durable (fsynced). Lock-free.
    #[must_use]
    pub fn synced(&self) -> u64 {
        self.synced.load(Ordering::Acquire)
    }

    /// Why the frontier failed, if it did.
    #[must_use]
    pub fn failure(&self) -> Option<String> {
        self.state.lock().failure.clone()
    }

    /// Record that every position below `end` is complete: `batches` batches fill
    /// `[appended, end)`. The caller serializes its appends. An `end` at or below the
    /// appended frontier is [`FrontierError::Behind`].
    pub fn publish_appended(&self, end: u64, batches: u64) -> Result<(), FrontierError> {
        let mut st = self.state.lock();
        if st.failure.is_some() {
            return Err(FrontierError::Failed);
        }
        if st.stopping {
            return Err(FrontierError::Stopped);
        }
        let before = st.appended_end;
        if end <= before {
            return Err(FrontierError::Behind);
        }
        let first_unsynced = before == st.synced_end;
        st.appended_end = end;
        st.hooks.appended(batches, first_unsynced);
        // Release: pairs with the Acquire in `appended()`.
        self.appended.store(end, Ordering::Release);
        // An append makes a sync due only when it finishes a fragment; demands and
        // stop wake the syncer themselves. A busy syncer reads the frontier again
        // before it waits.
        if end / self.fragment_bytes > before / self.fragment_bytes {
            st.hooks.completion_wake();
            self.syncer_cv.notify_one();
        }
        Ok(())
    }

    /// Ask the syncer to cover everything appended now, without waiting. Returns the
    /// position to pass to [`Frontier::wait_flush`].
    pub fn request_sync(&self) -> Result<u64, FrontierError> {
        let mut st = self.state.lock();
        if st.failure.is_some() {
            return Err(FrontierError::Failed);
        }
        st.hooks.flush_requested();
        let target = st.appended_end;
        if target > st.synced_end && st.demand_end < target {
            st.demand_end = target;
            self.syncer_cv.notify_one();
        }
        Ok(target)
    }

    /// Ask the syncer to run one explicit barrier round: cover everything appended
    /// now and apply the sync callback's barrier policy (for an owner log, adopt
    /// and sync the leased bytes, which publishes a durable-progress report).
    /// Never blocks: the demand is raised and the syncer is notified, and the round
    /// runs on the syncer thread. Returns the position to wait for and the raise
    /// epoch: the count of demands raised so far, which the serving round reports
    /// back through [`Frontier::note_barrier_served`] so a parked nudge can prove
    /// its own demand was served. Unlike [`Frontier::request_sync`], the demand
    /// also runs a round when nothing is appended above the synced frontier,
    /// because the round may still install a lagging root.
    ///
    /// # Errors
    /// [`FrontierError::Failed`] if the frontier failed, [`FrontierError::Stopped`]
    /// if its syncer ended: the condition can never become true in those states.
    pub fn request_barrier_sync(&self) -> Result<(u64, u64), FrontierError> {
        let mut st = self.state.lock();
        if st.failure.is_some() {
            return Err(FrontierError::Failed);
        }
        if st.syncer_exited {
            return Err(FrontierError::Stopped);
        }
        st.hooks.flush_requested();
        let target = st.appended_end;
        if target > st.synced_end && st.demand_end < target {
            st.demand_end = target;
        }
        // The flag alone must wake an idle syncer: a root catch-up round runs
        // even when the frontier is fully synced.
        st.barrier_demand = true;
        st.barrier_raises += 1;
        self.syncer_cv.notify_one();
        Ok((target, st.barrier_raises))
    }

    /// Take the queued barrier demand, if any. The sync callback calls this when
    /// it selects the policy of its round: a round that takes the demand runs the
    /// callback's barrier policy. One round consumes the demand; a request that
    /// arrives while a round runs raises it again for the next round. The returned
    /// epoch is the raise count at consume time: the round serves every demand
    /// raised up to it, because its adoption runs after this take.
    pub fn take_barrier_demand(&self) -> Option<u64> {
        let mut st = self.state.lock();
        if std::mem::take(&mut st.barrier_demand) {
            Some(st.barrier_raises)
        } else {
            None
        }
    }

    /// Publish a completed barrier round as having served every demand raised up
    /// to `epoch`. Called by the sync callback after its round persisted
    /// successfully, before it announces the advance: a parked nudge re-reads
    /// [`Frontier::barriers_served`] only after that announcement.
    pub fn note_barrier_served(&self, epoch: u64) {
        let mut st = self.state.lock();
        st.barriers_served = st.barriers_served.max(epoch);
    }

    /// The high-water of barrier raise epochs a completed round has served.
    pub fn barriers_served(&self) -> u64 {
        self.state.lock().barriers_served
    }

    /// Wait for the position returned by [`Frontier::request_sync`] to be synced and
    /// return the synced frontier. Counted as a flush wait if it blocks.
    pub fn wait_flush(&self, target: u64, deadline: Option<Instant>) -> Result<u64, FrontierError> {
        if self.synced() < target {
            self.wait_synced(target, deadline)?;
        }
        Ok(self.synced())
    }

    fn wait_synced(&self, target: u64, deadline: Option<Instant>) -> Result<(), FrontierError> {
        let waiting = hooks::Stopwatch::start();
        let mut st = self.state.lock();
        if st.demand_end < target {
            st.demand_end = target;
            self.syncer_cv.notify_one();
        }
        // Whether this call parked on its condition variable. Only such calls are counted:
        // the lock-free fast path and the re-check under the lock both return unparked.
        let mut parked = false;
        let outcome = loop {
            if st.synced_end >= target {
                break Ok(());
            }
            if st.failure.is_some() {
                break Err(FrontierError::Failed);
            }
            if st.syncer_exited {
                break Err(FrontierError::Stopped);
            }
            // First park of this call. The waiter holds the state lock from here until the
            // park below releases it. A test that sees the barrier count under the lock
            // therefore knows the waiter is parked or past its park, so it will be counted.
            if !parked {
                parked = true;
                st.hooks.parked_flush_wait();
                self.hooks.notify();
            }
            match deadline {
                None => self.synced_cv.wait(&mut st),
                Some(deadline) => {
                    if self.synced_cv.wait_until(&mut st, deadline).timed_out() {
                        // One last look: the condition may have held at the deadline.
                        break if st.synced_end >= target {
                            Ok(())
                        } else {
                            Err(FrontierError::Timeout)
                        };
                    }
                }
            }
        };
        if parked {
            st.hooks.flush_waited(waiting);
        }
        outcome
    }

    /// Poison the frontier. Every waiter and later completion gets [`FrontierError::Failed`].
    /// The first reason is kept.
    ///
    /// The notify runs under the state lock: waiters check `failure` under it
    /// and then park, and a parking_lot notify issued outside it can be dropped
    /// in that window.
    pub fn fail(&self, reason: &str) {
        let mut st = self.state.lock();
        st.failure.get_or_insert_with(|| reason.to_owned());
        self.wake_all();
    }

    /// Refuse new completions and let the syncer drain: one final fsync of the appended
    /// frontier, then exit. Waiters whose condition cannot become true get
    /// [`FrontierError::Stopped`].
    ///
    /// The notify runs under the state lock. Every waiter checks its predicate
    /// under that lock and then parks; parking_lot's `Condvar` registers a
    /// waiter only inside `wait`, so a notify issued between that check and the
    /// registration finds no waiter and is dropped.
    pub fn stop(&self) {
        let mut st = self.state.lock();
        st.stopping = true;
        self.wake_all();
    }

    /// True once the syncer thread ended: the drain completed, the frontier
    /// stopped or failed, or the thread panicked. A barrier demand raised now can
    /// never run.
    #[must_use]
    pub fn syncer_exited(&self) -> bool {
        self.state.lock().syncer_exited
    }

    fn wake_all(&self) {
        self.synced_cv.notify_all();
        self.syncer_cv.notify_all();
    }

    /// Block until an fsync is due and return its target, the whole appended frontier.
    /// Returns `None` when the frontier failed, or stopped with nothing left to sync.
    /// One call to the sync callback therefore covers every position appended so far:
    /// group commit.
    pub(super) fn next_capture(&self) -> Option<u64> {
        let mut st = self.state.lock();
        loop {
            if st.failure.is_some() {
                return None;
            }
            if st.appended_end > st.synced_end || st.barrier_demand {
                // A fragment finalized since the last sync: the appended frontier is past
                // a fragment boundary that lies above the synced frontier.
                let finalized = st.appended_end - st.appended_end % self.fragment_bytes;
                let due = st.stopping
                    || st.barrier_demand
                    || st.demand_end > st.synced_end
                    || finalized > st.synced_end;
                if due {
                    let lag_bytes = st.appended_end - st.synced_end;
                    st.hooks.captured(lag_bytes);
                    return Some(st.appended_end);
                }
                st.hooks.undue_round();
                self.hooks.notify();
                // Fragment, demand, stop and failure changes notify the syncer.
                self.syncer_cv.wait(&mut st);
            } else if st.stopping {
                return None;
            } else {
                self.syncer_cv.wait(&mut st);
            }
        }
    }

    /// Publish a completed fsync of `captured`, which actually covered
    /// `synced_end`. A live barrier round adopts leased frames after selecting
    /// `captured`, so the persisted end can be above the captured end; publish
    /// the actual durable end so the synced frontier does not lag adoption.
    pub(super) fn finish_sync(&self, captured: u64, synced_end: u64) {
        let mut st = self.state.lock();
        let end = synced_end.max(captured);
        let bytes = end.saturating_sub(st.synced_end);
        st.synced_end = end;
        let more_unsynced = st.appended_end > end;
        st.hooks.synced(bytes, more_unsynced);
        // Release: pairs with the Acquire in `synced()`. The fsync returned before this
        // store, so a reader that sees the new value sees durable data.
        self.synced.store(end, Ordering::Release);
        // Notified under the state lock, which every `wait_synced`/`wait_flush`
        // predicate is checked under: a parking_lot notify outside it can find
        // no registered waiter and be dropped.
        self.synced_cv.notify_all();
        self.hooks.notify();
    }

    fn fail_sync(&self, reason: String) {
        let mut st = self.state.lock();
        st.hooks.sync_failed();
        st.failure.get_or_insert(reason);
        self.wake_all();
    }
}
