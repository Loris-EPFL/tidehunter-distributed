//! Leased-window occupancy sampling for one measured distributed phase.
//!
//! The engine exports cumulative counters through `SuiDb::live_nvmeof_stats()`:
//! `leased_slots_in_flight` (sum of frames in flight per submission),
//! `leased_slots_in_flight_samples` (one per sealed frame), and
//! `max_leased_slots_in_flight` (the per-producer peak). One producer is one
//! live owner client. The row mean is the delta sum divided by the delta
//! samples; the row max is the largest peak observed while the phase ran.
//! Sampling keeps only aggregates (bounded memory) and stops when the phase
//! ends.

use std::sync::mpsc::{RecvTimeoutError, SyncSender, sync_channel};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// How often the sampler snapshots the engine counters. A snapshot takes the
/// registry lock briefly, so this stays well below the engine's frame rate.
pub const OCCUPANCY_SAMPLE_INTERVAL: Duration = Duration::from_millis(50);

/// Cumulative engine occupancy counters at one instant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OccupancySnapshot {
    pub frames_in_flight_sum: u64,
    pub frames_in_flight_samples: u64,
    pub max_frames_in_flight: u64,
    /// `live_nvme.leased_write_window` (None when the prepared document uses
    /// the session append window).
    pub write_window: Option<u64>,
    /// Effective `live_leased_write_window_bound` from the effective config.
    pub write_window_bound: Option<u64>,
    /// Packed-mode frames whose page flush the accumulation policy deferred.
    pub leased_packed_page_deferrals: u64,
    /// Summed append-to-covering-flush delay of those deferred frames, in ns.
    pub leased_packed_page_deferral_ns: u64,
    /// Packed-mode frames whose flush an in-flight page write blocked.
    pub leased_packed_page_overlap_waits: u64,
    /// Summed append-to-covering-flush delay of those blocked frames, in ns.
    pub leased_packed_page_overlap_wait_ns: u64,
    /// Summed owner-side write submission-to-completion time (`leased_write_ns`),
    /// in ns. For packed frames each sample starts at frame submission and ends
    /// at the covering page write's CQE harvest, so it includes any packed-page
    /// overlap wait and worker wake as well as the page write.
    pub leased_write_ns: u64,
    /// Samples of `leased_write_ns`; zero means unavailable.
    pub leased_write_samples: u64,
    /// Caller-inline reads that fell back to the lane because live drains were pending.
    pub read_inline_fallback_drain: u64,
    /// Caller-inline reads that fell back because every lane was in a control turn.
    pub read_inline_fallback_busy: u64,
    /// Caller-inline reads that fell back because the inline ring or cache was unavailable.
    pub read_inline_fallback_ring: u64,
    /// Caller-inline reads that fell back because no cached grant was ready
    /// (including a lost cached controller).
    pub read_inline_fallback_grant: u64,
    /// Caller-inline reads that fell back because flight admission credit was exhausted.
    pub read_inline_fallback_credit: u64,
    /// Caller-inline reads that fell back because admission was paused.
    pub read_inline_fallback_paused: u64,
    /// Caller-inline reads that joined an existing coalesced flight.
    pub read_inline_fallback_coalesced: u64,
    /// Contended attempts to reap a shared inline flight (leader contention).
    pub live_inline_reap_contentions: u64,
    /// Handoffs of an inline reap from one caller to another.
    pub live_inline_reap_handoffs: u64,
}

/// Occupancy of one measured row.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct OccupancySummary {
    pub mean_frames_in_flight_per_owner: f64,
    pub max_frames_in_flight_per_owner: u64,
    /// Sealed-frame submissions observed in the row (delta sample count).
    pub engine_samples: u64,
    pub write_window: Option<u64>,
    pub write_window_bound: Option<u64>,
    /// Packed-page flush deferral events (W2) in the row.
    pub leased_packed_page_deferrals: u64,
    /// Total packed-page flush deferral time in ns (W2).
    pub leased_packed_page_deferral_ns: u64,
    /// Packed-page overlap wait events (W3) in the row.
    pub leased_packed_page_overlap_waits: u64,
    /// Total packed-page overlap wait time in ns (W3).
    pub leased_packed_page_overlap_wait_ns: u64,
    /// Row delta of owner-side write submission-to-completion time in ns.
    pub leased_write_ns: u64,
    /// Row delta of the sampled owner-side write completions.
    pub leased_write_samples: u64,
    /// Row delta of caller-inline reads that fell back because drains were pending.
    pub read_inline_fallback_drain: u64,
    /// Row delta of caller-inline reads that fell back because lanes were busy.
    pub read_inline_fallback_busy: u64,
    /// Row delta of caller-inline reads that fell back because the ring was unavailable.
    pub read_inline_fallback_ring: u64,
    /// Row delta of caller-inline reads that fell back for lack of a cached grant.
    pub read_inline_fallback_grant: u64,
    /// Row delta of caller-inline reads that fell back for lack of credit.
    pub read_inline_fallback_credit: u64,
    /// Row delta of caller-inline reads that fell back because admission was paused.
    pub read_inline_fallback_paused: u64,
    /// Row delta of caller-inline reads that joined a coalesced flight.
    pub read_inline_fallback_coalesced: u64,
    /// Sum of all caller-inline fallback deltas in the row.
    pub read_inline_fallbacks: u64,
    /// Row delta of contended inline-flight reap attempts.
    pub live_inline_reap_contentions: u64,
    /// Row delta of inline reap handoffs between callers.
    pub live_inline_reap_handoffs: u64,
}

impl OccupancySummary {
    fn from_snapshots(
        baseline: OccupancySnapshot,
        final_snapshot: OccupancySnapshot,
        observed_max: u64,
    ) -> Self {
        let sum = final_snapshot
            .frames_in_flight_sum
            .saturating_sub(baseline.frames_in_flight_sum);
        let samples = final_snapshot
            .frames_in_flight_samples
            .saturating_sub(baseline.frames_in_flight_samples);
        let mean = if samples == 0 {
            0.0
        } else {
            sum as f64 / samples as f64
        };
        let max = if samples == 0 {
            0
        } else {
            observed_max.max(final_snapshot.max_frames_in_flight)
        };
        let packed_delta = |current: u64, base: u64| current.saturating_sub(base);
        Self {
            mean_frames_in_flight_per_owner: mean,
            max_frames_in_flight_per_owner: max,
            engine_samples: samples,
            write_window: final_snapshot.write_window.or(baseline.write_window),
            write_window_bound: final_snapshot
                .write_window_bound
                .or(baseline.write_window_bound),
            leased_packed_page_deferrals: packed_delta(
                final_snapshot.leased_packed_page_deferrals,
                baseline.leased_packed_page_deferrals,
            ),
            leased_packed_page_deferral_ns: packed_delta(
                final_snapshot.leased_packed_page_deferral_ns,
                baseline.leased_packed_page_deferral_ns,
            ),
            leased_packed_page_overlap_waits: packed_delta(
                final_snapshot.leased_packed_page_overlap_waits,
                baseline.leased_packed_page_overlap_waits,
            ),
            leased_packed_page_overlap_wait_ns: packed_delta(
                final_snapshot.leased_packed_page_overlap_wait_ns,
                baseline.leased_packed_page_overlap_wait_ns,
            ),
            leased_write_ns: packed_delta(final_snapshot.leased_write_ns, baseline.leased_write_ns),
            leased_write_samples: packed_delta(
                final_snapshot.leased_write_samples,
                baseline.leased_write_samples,
            ),
            read_inline_fallback_drain: packed_delta(
                final_snapshot.read_inline_fallback_drain,
                baseline.read_inline_fallback_drain,
            ),
            read_inline_fallback_busy: packed_delta(
                final_snapshot.read_inline_fallback_busy,
                baseline.read_inline_fallback_busy,
            ),
            read_inline_fallback_ring: packed_delta(
                final_snapshot.read_inline_fallback_ring,
                baseline.read_inline_fallback_ring,
            ),
            read_inline_fallback_grant: packed_delta(
                final_snapshot.read_inline_fallback_grant,
                baseline.read_inline_fallback_grant,
            ),
            read_inline_fallback_credit: packed_delta(
                final_snapshot.read_inline_fallback_credit,
                baseline.read_inline_fallback_credit,
            ),
            read_inline_fallback_paused: packed_delta(
                final_snapshot.read_inline_fallback_paused,
                baseline.read_inline_fallback_paused,
            ),
            read_inline_fallback_coalesced: packed_delta(
                final_snapshot.read_inline_fallback_coalesced,
                baseline.read_inline_fallback_coalesced,
            ),
            read_inline_fallbacks: packed_delta(
                final_snapshot.read_inline_fallback_drain,
                baseline.read_inline_fallback_drain,
            )
            .saturating_add(packed_delta(
                final_snapshot.read_inline_fallback_busy,
                baseline.read_inline_fallback_busy,
            ))
            .saturating_add(packed_delta(
                final_snapshot.read_inline_fallback_ring,
                baseline.read_inline_fallback_ring,
            ))
            .saturating_add(packed_delta(
                final_snapshot.read_inline_fallback_grant,
                baseline.read_inline_fallback_grant,
            ))
            .saturating_add(packed_delta(
                final_snapshot.read_inline_fallback_credit,
                baseline.read_inline_fallback_credit,
            ))
            .saturating_add(packed_delta(
                final_snapshot.read_inline_fallback_paused,
                baseline.read_inline_fallback_paused,
            ))
            .saturating_add(packed_delta(
                final_snapshot.read_inline_fallback_coalesced,
                baseline.read_inline_fallback_coalesced,
            )),
            live_inline_reap_contentions: packed_delta(
                final_snapshot.live_inline_reap_contentions,
                baseline.live_inline_reap_contentions,
            ),
            live_inline_reap_handoffs: packed_delta(
                final_snapshot.live_inline_reap_handoffs,
                baseline.live_inline_reap_handoffs,
            ),
        }
    }
}

#[derive(Default)]
struct Accumulator {
    observed_max: u64,
}

/// Runs a bounded-interval sampler thread for one phase. Dropping or calling
/// [`Self::finish`] stops and joins the thread; only aggregates are kept.
pub struct OccupancySampler {
    stop: Option<SyncSender<()>>,
    handle: Option<JoinHandle<(Accumulator, Option<OccupancySnapshot>)>>,
    baseline: OccupancySnapshot,
}

impl OccupancySampler {
    /// Starts sampling when the source exposes occupancy (None otherwise, no
    /// thread is spawned). `snapshot` is called once synchronously for the
    /// baseline, on each tick, and once when stopping for the final snapshot.
    pub fn start<F>(snapshot: F, interval: Duration) -> Option<Self>
    where
        F: Fn() -> Option<OccupancySnapshot> + Send + Sync + 'static,
    {
        let baseline = snapshot()?;
        let interval = if interval.is_zero() {
            Duration::from_millis(1)
        } else {
            interval
        };
        let (stop, receiver) = sync_channel(1);
        let handle = thread::Builder::new()
            .name("occupancy-sampler".to_owned())
            .spawn(move || {
                let mut accumulator = Accumulator::default();
                loop {
                    match receiver.recv_timeout(interval) {
                        Ok(()) | Err(RecvTimeoutError::Disconnected) => break,
                        Err(RecvTimeoutError::Timeout) => {
                            if let Some(sample) = snapshot() {
                                accumulator.observed_max =
                                    accumulator.observed_max.max(sample.max_frames_in_flight);
                            }
                        }
                    }
                }
                let final_snapshot = snapshot();
                (accumulator, final_snapshot)
            })
            .ok()?;
        Some(Self {
            stop: Some(stop),
            handle: Some(handle),
            baseline,
        })
    }

    fn stop_and_join(&mut self) -> Option<(Accumulator, Option<OccupancySnapshot>)> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.try_send(());
        }
        self.handle.take()?.join().ok()
    }

    /// Stops the thread and returns the row's mean and max occupancy.
    pub fn finish(mut self) -> OccupancySummary {
        let (accumulator, final_snapshot) = self
            .stop_and_join()
            .unwrap_or_else(|| (Accumulator::default(), None));
        let final_snapshot = final_snapshot.unwrap_or(self.baseline);
        OccupancySummary::from_snapshots(self.baseline, final_snapshot, accumulator.observed_max)
    }
}

impl Drop for OccupancySampler {
    fn drop(&mut self) {
        let _ = self.stop_and_join();
    }
}

#[cfg(test)]
mod tests;
