//! Paces the index save that ends a relocation stripe
//! (`HybridIndexConfig::paced_cleanup_save`, off by default).
//!
//! The save asks the flushers for [`SAVE_CHUNK_CELLS`] cells, waits for them
//! and pauses while callers are busy writing. Only the relocation thread
//! waits, with no row or region lock; it keeps the single-flight pass lock,
//! which no put takes. The order of the durable steps is that of the unpaced
//! save. After a bound it goes on in chunks without pauses, a little slower
//! than the unpaced save.
//!
//! Memory needs no bound here: a paced save holds no state of its own, the
//! re-points were written during the copy, and writes still flush a cell by
//! its size.

use super::table::TableInner;
use crate::distributed::storage::LocalDbError;
use parking_lot::{Condvar, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Cells of one chunk: at most this many flushes of a paced save are pending.
pub(crate) const SAVE_CHUNK_CELLS: usize = 1024;
/// Pause after a chunk while writers are busy, in times the chunk took.
const BUSY_PAUSE_PER_CHUNK: u32 = 3;
/// A paced save goes full speed once the value bytes of this many root
/// intervals (`snapshot_written_bytes`) were published since it began:
/// recovery replays them on top of what it replays without pacing, and dead
/// files wait as long. 32 GiB at the default interval.
const REPLAY_INTERVALS: u64 = 4;
/// The most those bytes may be at any configured interval: below native's
/// 128 GiB default interval (`config.rs:246`).
const REPLAY_LIMIT_MAX: u64 = 32 << 30;
/// Longest stretch of a pause between two looks at the bounds and the signal.
const PAUSE_SLICE: Duration = Duration::from_millis(100);
/// A lower rate of published value bytes counts as idle.
const IDLE_BYTES_PER_SEC: u64 = 1 << 20;
/// Consecutive slow samples before busy writers count as idle.
const IDLE_SAMPLES: u8 = 3;

/// Whether callers are busy writing, from samples of the published value byte
/// counter, which relocation copies do not advance. Busy above half the recent
/// peak rate, idle after [`IDLE_SAMPLES`] samples below a quarter of it: with
/// closed-loop callers the save itself lowers the rate, and the gap keeps that
/// from switching the signal back and forth.
#[derive(Debug, Default)]
pub(crate) struct WriterLoad {
    last: Option<(Instant, u64)>,
    peak: u64,
    slow_samples: u8,
    busy: bool,
}

impl WriterLoad {
    /// Takes the counter `bytes` read at `now`; returns whether writers are
    /// busy.
    pub(crate) fn sample(&mut self, now: Instant, bytes: u64) -> bool {
        let Some((at, before)) = self.last.replace((now, bytes)) else {
            return self.busy;
        };
        let nanos = now.saturating_duration_since(at).as_nanos().max(1);
        let rate = u128::from(bytes.saturating_sub(before)) * 1_000_000_000 / nanos;
        let rate = u64::try_from(rate).unwrap_or(u64::MAX);
        // Without a higher rate the peak halves in about 90 samples.
        self.peak = rate.max(self.peak - self.peak / 128);
        let active = rate >= IDLE_BYTES_PER_SEC;
        if !self.busy {
            self.busy = active && rate > self.peak / 2;
        } else if active && rate >= self.peak / 4 {
            self.slow_samples = 0;
        } else {
            self.slow_samples += 1;
            if self.slow_samples == IDLE_SAMPLES {
                self.busy = false;
                self.slow_samples = 0;
            }
        }
        self.busy
    }
}

/// Where a paused save waits, so that a cancelled pass ends the pause at once.
#[derive(Debug, Default)]
pub(crate) struct PauseGate {
    lock: Mutex<()>,
    woken: Condvar,
}

impl PauseGate {
    /// Waits `time`, less if [`Self::wake`] follows a set `cancel`.
    fn wait(&self, cancel: &AtomicBool, time: Duration) {
        let mut guard = self.lock.lock();
        // Relaxed: the canceller sets the flag before it takes `lock`, held
        // here until the wait releases it.
        if !cancel.load(Ordering::Relaxed) {
            let _ = self.woken.wait_for(&mut guard, time);
        }
    }

    pub(crate) fn wake(&self) {
        let _guard = self.lock.lock();
        self.woken.notify_all();
    }
}

/// What the caller of a paced save watches for it.
pub(crate) struct PaceSignals<'a> {
    /// Set to end the pass; [`PauseGate::wake`] follows.
    pub(crate) cancel: &'a AtomicBool,
    pub(crate) gate: &'a PauseGate,
    /// An owner stream is past half of a limit.
    pub(crate) owner_near_full: &'a dyn Fn() -> bool,
}

/// Why a pause ended, the metric label.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum End {
    Elapsed,
    Idle,
    /// The replay bound: no further pause in this save.
    Replay,
    /// The owner room bound: no further pause in this save.
    OwnerRoom,
    Cancel,
}

impl End {
    fn label(self) -> &'static str {
        match self {
            Self::Elapsed => "elapsed",
            Self::Idle => "idle",
            Self::Replay => "replay",
            Self::OwnerRoom => "owner_room",
            Self::Cancel => "cancel",
        }
    }
}

/// Test override of one table's pacing.
#[cfg(test)]
pub(crate) struct SavePaceTest {
    pub(crate) chunk_cells: usize,
    /// The wanted pause after a chunk, whatever it took.
    pub(crate) pause: Duration,
    /// Replaces the sampled writer signal.
    pub(crate) busy: bool,
    /// Runs as each pause starts.
    pub(crate) on_pause: std::sync::Arc<dyn Fn() + Send + Sync>,
}

/// The pacing of one save.
pub(crate) struct SavePace<'a> {
    table: &'a TableInner,
    signals: &'a PaceSignals<'a>,
    started: Instant,
    /// The value byte counter at the start.
    start_bytes: u64,
    replay_limit: u64,
    /// A bound was reached: no further pause.
    full_speed: bool,
}

impl<'a> SavePace<'a> {
    pub(crate) fn new(table: &'a TableInner, signals: &'a PaceSignals<'a>) -> Self {
        Self {
            table,
            signals,
            started: Instant::now(),
            start_bytes: table.value_bytes(),
            replay_limit: replay_limit(table.config().snapshot_written_bytes),
            full_speed: false,
        }
    }

    pub(crate) fn chunk_cells(&self) -> usize {
        #[cfg(test)]
        if let Some(test) = self.table.save_pace_test().as_ref() {
            return test.chunk_cells;
        }
        SAVE_CHUNK_CELLS
    }

    /// Pauses after a chunk that took `chunk_time`, with `cells_left` to ask
    /// for, while writers are busy and no bound is reached.
    ///
    /// # Errors
    /// The pass was cancelled: the save must store nothing.
    pub(crate) fn pause(
        &mut self,
        cells_left: usize,
        chunk_time: Duration,
    ) -> Result<(), LocalDbError> {
        // Relaxed: a cancellation hint, ordered for a waiter by the gate.
        if self.signals.cancel.load(Ordering::Relaxed) {
            return Err(cancelled());
        }
        if self.full_speed || cells_left == 0 {
            return Ok(());
        }
        if let Some(end) = self.bound() {
            self.record(end, Duration::ZERO);
            return Ok(());
        }
        if !self.busy() {
            return Ok(());
        }
        #[allow(unused_mut, reason = "a test replaces the wanted pause")]
        let mut wanted = chunk_time * BUSY_PAUSE_PER_CHUNK;
        #[cfg(test)]
        let on_pause = self.table.save_pace_test().as_ref().map(|test| {
            wanted = test.pause;
            std::sync::Arc::clone(&test.on_pause)
        });
        #[cfg(test)]
        if let Some(on_pause) = on_pause {
            on_pause();
        }
        let chunks_left = cells_left.div_ceil(self.chunk_cells());
        let pause = pause_within_limit(
            wanted,
            chunk_time,
            u32::try_from(chunks_left).unwrap_or(u32::MAX),
            self.written(),
            self.replay_limit,
            self.started.elapsed(),
        );
        let paused = Instant::now();
        let end = loop {
            let left = pause.saturating_sub(paused.elapsed());
            if left.is_zero() {
                break End::Elapsed;
            }
            self.signals
                .gate
                .wait(self.signals.cancel, left.min(PAUSE_SLICE));
            // Relaxed: as above.
            if self.signals.cancel.load(Ordering::Relaxed) {
                break End::Cancel;
            }
            if let Some(end) = self.bound() {
                break end;
            }
            if !self.busy() {
                break End::Idle;
            }
        };
        self.record(end, paused.elapsed());
        if end == End::Cancel {
            return Err(cancelled());
        }
        Ok(())
    }

    fn busy(&self) -> bool {
        #[cfg(test)]
        if let Some(test) = self.table.save_pace_test().as_ref() {
            return test.busy;
        }
        self.table.writers_busy()
    }

    fn written(&self) -> u64 {
        self.table.value_bytes().saturating_sub(self.start_bytes)
    }

    /// The bound reached now, after which the save runs at full speed.
    fn bound(&mut self) -> Option<End> {
        let end = if self.written() >= self.replay_limit {
            End::Replay
        } else if (self.signals.owner_near_full)() {
            End::OwnerRoom
        } else {
            return None;
        };
        self.full_speed = true;
        Some(end)
    }

    fn record(&self, end: End, paused: Duration) {
        let metrics = self.table.metrics();
        metrics
            .relocation_save_paused_mcs
            .inc_by(u64::try_from(paused.as_micros()).unwrap_or(u64::MAX));
        metrics
            .relocation_save_pause_ends
            .with_label_values(&[end.label()])
            .inc();
    }
}

fn cancelled() -> LocalDbError {
    LocalDbError::new("relocation pass cancelled by shutdown")
}

/// The value bytes published since a paced save began at which it goes full
/// speed, at a root interval of `snapshot_written_bytes`.
fn replay_limit(snapshot_written_bytes: u64) -> u64 {
    snapshot_written_bytes
        .saturating_mul(REPLAY_INTERVALS)
        .min(REPLAY_LIMIT_MAX)
}

/// `wanted`, cut so that `chunks_left` more chunks of `chunk_time`, each with
/// its pause, fit before `written` reaches `limit` at the mean rate of the
/// `elapsed` time since the save began.
fn pause_within_limit(
    wanted: Duration,
    chunk_time: Duration,
    chunks_left: u32,
    written: u64,
    limit: u64,
    elapsed: Duration,
) -> Duration {
    if written == 0 {
        return wanted;
    }
    let headroom = limit.saturating_sub(written) as f64 / written as f64;
    let per_chunk = elapsed.mul_f64(headroom) / chunks_left.max(1);
    wanted.min(per_chunk.saturating_sub(chunk_time))
}

#[cfg(test)]
#[path = "pacing_tests.rs"]
mod tests;
