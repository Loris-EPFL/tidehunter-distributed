//! The space of deleted values comes back only through relocation, which the
//! engine runs when asked: one pass copies what is live in the oldest
//! `relocation_max_reclaim_pct` percent of each server's log and frees the
//! files behind it. After a deletion a thread here asks once per interval,
//! `ceil(200 / relocation_max_reclaim_pct)` times, which covers the log that
//! was there at the deletion almost whole.
//!
//! As single-node TideHunter, a pass moves nothing unless a write lands while it
//! scans, and a storage node can be quiet for longer than a scan. So for the
//! first moments of each pass the thread writes a small record every few
//! milliseconds.
//!
//! The count is in memory: after a restart the next deletion starts it again,
//! and its passes free what was left before the restart too.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use tidehunter::distributed::sui;
use tidehunter::key_shape::KeySpace;

use crate::Result;

/// Between two records at the start of a pass: below the time a pass scans.
const TICK: Duration = Duration::from_millis(2);
/// How long after a request the records go on; one during the scan is enough.
const SCAN_WINDOW: Duration = Duration::from_secs(1);
/// The one key of the records, in a keyspace of its own.
pub(crate) const TICK_KEY: [u8; 4] = [0; 4];

pub(crate) struct Reclaim {
    /// Passes owed since the last deletion. It only says whether to ask for a
    /// pass and orders no other memory, so every access is `Relaxed`.
    owed: Arc<AtomicU32>,
    sweep: u32,
    /// Dropping it ends the thread.
    stop: Option<mpsc::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Reclaim {
    /// An interval of zero, or a percentage of zero, never asks.
    pub(crate) fn start(
        db: &Arc<sui::Db>,
        ticks: KeySpace,
        interval: Duration,
        percent: u8,
    ) -> Result<Self> {
        let mut reclaim = Self {
            owed: Arc::new(AtomicU32::new(0)),
            sweep: 0,
            stop: None,
            thread: None,
        };
        if interval.is_zero() || percent == 0 {
            return Ok(reclaim);
        }
        reclaim.sweep = 200_u32.div_ceil(percent.into());
        let (stop, stopped) = mpsc::channel::<()>();
        let (owed, db) = (Arc::clone(&reclaim.owed), Arc::clone(db));
        let thread = std::thread::Builder::new()
            .name("walrus-store-reclaim".into())
            .spawn(move || run(&db, ticks, interval, &owed, &stopped))?;
        reclaim.stop = Some(stop);
        reclaim.thread = Some(thread);
        Ok(reclaim)
    }

    pub(crate) fn deleted(&self) {
        self.owed.store(self.sweep, Ordering::Relaxed);
    }
}

/// Returns when the store drops, or when the database stops: then every call of
/// the store fails too.
fn run(
    db: &Arc<sui::Db>,
    ticks: KeySpace,
    interval: Duration,
    owed: &AtomicU32,
    stopped: &mpsc::Receiver<()>,
) {
    let mut next_pass = Instant::now() + interval;
    let mut ticks_until = Instant::now();
    loop {
        let now = Instant::now();
        let wait = if now < ticks_until {
            TICK
        } else {
            next_pass.saturating_duration_since(now)
        };
        if stopped.recv_timeout(wait) != Err(RecvTimeoutError::Timeout) {
            return;
        }
        let now = Instant::now();
        if now >= next_pass {
            next_pass = now + interval;
            if owed.load(Ordering::Relaxed) > 0 {
                // Returns at once; a request during a pass is served after it.
                if db.start_relocation().is_err() {
                    return;
                }
                // No underflow: only this thread lowers the count, and it was
                // above zero; a deletion meanwhile only raises it.
                owed.fetch_sub(1, Ordering::Relaxed);
                ticks_until = now + interval.min(SCAN_WINDOW);
            }
        }
        if now < ticks_until && db.insert(ticks, TICK_KEY.to_vec(), Vec::new()).is_err() {
            return;
        }
    }
}

impl Drop for Reclaim {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            // The thread has nothing to report.
            let _ = thread.join();
        }
    }
}
