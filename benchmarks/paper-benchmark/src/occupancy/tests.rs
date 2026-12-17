use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Instant;

#[test]
fn sampler_is_absent_without_an_occupancy_source() {
    let sampler = OccupancySampler::start(|| None, Duration::from_millis(1));
    assert!(
        sampler.is_none(),
        "a backend with no occupancy counters must not spawn a sampler"
    );
}

#[test]
fn sampler_computes_mean_and_max_and_stops_with_the_phase() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let (signal, ticks) = mpsc::sync_channel(1);
    let sampler = OccupancySampler::start(
        move || {
            let tick = counter.fetch_add(1, Ordering::SeqCst);
            if tick == 0 {
                return Some(OccupancySnapshot {
                    frames_in_flight_sum: 0,
                    frames_in_flight_samples: 0,
                    max_frames_in_flight: 0,
                    write_window: Some(4),
                    write_window_bound: Some(4),
                    leased_packed_page_deferrals: 0,
                    leased_packed_page_deferral_ns: 0,
                    leased_packed_page_overlap_waits: 0,
                    leased_packed_page_overlap_wait_ns: 0,
                    ..OccupancySnapshot::default()
                });
            }
            let _ = signal.try_send(());
            Some(OccupancySnapshot {
                frames_in_flight_sum: 4 * tick as u64,
                frames_in_flight_samples: tick as u64,
                max_frames_in_flight: tick as u64,
                write_window: Some(4),
                write_window_bound: Some(4),
                leased_packed_page_deferrals: 0,
                leased_packed_page_deferral_ns: 0,
                leased_packed_page_overlap_waits: 0,
                leased_packed_page_overlap_wait_ns: 0,
                ..OccupancySnapshot::default()
            })
        },
        Duration::ZERO,
    )
    .expect("sampler starts when snapshots exist");
    ticks
        .recv_timeout(Duration::from_secs(5))
        .expect("sampler must take a tick while the phase runs");
    let started = Instant::now();
    let summary = sampler.finish();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "finishing the phase must stop and join the sampler promptly"
    );
    assert!(
        summary.engine_samples >= 1,
        "the row must observe at least one sealed-frame sample: {summary:?}"
    );
    assert!(
        (summary.mean_frames_in_flight_per_owner - 4.0).abs() < 1e-9,
        "the delta sum divided by delta samples is the per-owner mean: {summary:?}"
    );
    assert_eq!(
        summary.max_frames_in_flight_per_owner, summary.engine_samples,
        "the observed peak must follow the snapshot maximum"
    );
    assert_eq!(summary.write_window, Some(4), "write window passthrough");
    assert_eq!(
        summary.write_window_bound,
        Some(4),
        "write window bound passthrough"
    );
    let calls_after_finish = calls.load(Ordering::SeqCst);
    assert!(
        calls_after_finish > 1,
        "the sampler must have taken baseline, tick and final snapshots"
    );
}

#[test]
fn dropping_the_sampler_stops_the_thread() {
    let counter = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&counter);
    let sampler = OccupancySampler::start(
        move || {
            let tick = observed.fetch_add(1, Ordering::SeqCst) as u64;
            Some(OccupancySnapshot {
                frames_in_flight_sum: tick,
                frames_in_flight_samples: 1,
                max_frames_in_flight: 1,
                write_window: None,
                write_window_bound: Some(8),
                leased_packed_page_deferrals: 0,
                leased_packed_page_deferral_ns: 0,
                leased_packed_page_overlap_waits: 0,
                leased_packed_page_overlap_wait_ns: 0,
                ..OccupancySnapshot::default()
            })
        },
        Duration::from_millis(1),
    )
    .expect("sampler starts");
    let calls_before_drop = counter.load(Ordering::SeqCst);
    let started = Instant::now();
    drop(sampler);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "drop must join the sampler thread promptly"
    );
    assert!(
        counter.load(Ordering::SeqCst) >= calls_before_drop,
        "the final snapshot is taken on stop"
    );
}

#[test]
fn read_only_row_reports_zero_occupancy() {
    let baseline = OccupancySnapshot {
        frames_in_flight_sum: 10,
        frames_in_flight_samples: 2,
        max_frames_in_flight: 5,
        write_window: None,
        write_window_bound: Some(8),
        leased_packed_page_deferrals: 0,
        leased_packed_page_deferral_ns: 0,
        leased_packed_page_overlap_waits: 0,
        leased_packed_page_overlap_wait_ns: 0,
        ..OccupancySnapshot::default()
    };
    let summary = OccupancySummary::from_snapshots(baseline, baseline, 0);
    assert_eq!(
        summary.mean_frames_in_flight_per_owner, 0.0,
        "no new sealed frames means zero mean"
    );
    assert_eq!(
        summary.max_frames_in_flight_per_owner, 0,
        "no new sealed frames means zero row max"
    );
    assert_eq!(summary.engine_samples, 0, "no new submissions");
    assert_eq!(summary.write_window_bound, Some(8), "bound preserved");
}

#[test]
fn packed_page_wait_counters_are_row_deltas() {
    let baseline = OccupancySnapshot {
        leased_packed_page_deferrals: 10,
        leased_packed_page_deferral_ns: 1_000,
        leased_packed_page_overlap_waits: 4,
        leased_packed_page_overlap_wait_ns: 500,
        leased_write_ns: 2_000,
        leased_write_samples: 10,
        write_window_bound: Some(8),
        ..OccupancySnapshot::default()
    };
    let final_snapshot = OccupancySnapshot {
        frames_in_flight_sum: 2,
        frames_in_flight_samples: 1,
        max_frames_in_flight: 1,
        leased_packed_page_deferrals: 13,
        leased_packed_page_deferral_ns: 4_500,
        leased_packed_page_overlap_waits: 6,
        leased_packed_page_overlap_wait_ns: 900,
        leased_write_ns: 5_000,
        leased_write_samples: 12,
        write_window_bound: Some(8),
        ..OccupancySnapshot::default()
    };
    let summary = OccupancySummary::from_snapshots(baseline, final_snapshot, 1);
    assert_eq!(
        summary.leased_packed_page_deferrals, 3,
        "W2 events are the baseline-to-final delta"
    );
    assert_eq!(
        summary.leased_packed_page_deferral_ns, 3_500,
        "W2 total ns is the baseline-to-final delta"
    );
    assert_eq!(
        summary.leased_packed_page_overlap_waits, 2,
        "W3 events are the baseline-to-final delta"
    );
    assert_eq!(
        summary.leased_packed_page_overlap_wait_ns, 400,
        "W3 total ns is the baseline-to-final delta"
    );
    assert_eq!(
        summary.leased_write_ns, 3_000,
        "owner write latency ns is the baseline-to-final delta"
    );
    assert_eq!(
        summary.leased_write_samples, 2,
        "owner write latency samples are the baseline-to-final delta"
    );
}

#[test]
fn inline_reap_counters_are_row_deltas() {
    let baseline = OccupancySnapshot {
        live_inline_reap_contentions: 4,
        live_inline_reap_handoffs: 9,
        ..OccupancySnapshot::default()
    };
    let final_snapshot = OccupancySnapshot {
        live_inline_reap_contentions: 17,
        live_inline_reap_handoffs: 9,
        ..OccupancySnapshot::default()
    };
    let summary = OccupancySummary::from_snapshots(baseline, final_snapshot, 0);
    assert_eq!(
        summary.live_inline_reap_contentions, 13,
        "reap contentions are the baseline-to-final delta"
    );
    assert_eq!(
        summary.live_inline_reap_handoffs, 0,
        "unchanged reap handoffs have a zero delta"
    );
}

#[test]
fn read_inline_fallback_counters_are_row_deltas_and_sum() {
    let baseline = OccupancySnapshot {
        read_inline_fallback_drain: 1,
        read_inline_fallback_busy: 2,
        read_inline_fallback_ring: 3,
        read_inline_fallback_grant: 4,
        read_inline_fallback_credit: 5,
        read_inline_fallback_paused: 6,
        read_inline_fallback_coalesced: 7,
        ..OccupancySnapshot::default()
    };
    let final_snapshot = OccupancySnapshot {
        read_inline_fallback_drain: 2,
        read_inline_fallback_busy: 4,
        read_inline_fallback_ring: 3,
        read_inline_fallback_grant: 9,
        read_inline_fallback_credit: 5,
        read_inline_fallback_paused: 8,
        read_inline_fallback_coalesced: 7,
        ..OccupancySnapshot::default()
    };
    let summary = OccupancySummary::from_snapshots(baseline, final_snapshot, 0);
    assert_eq!(
        summary.read_inline_fallback_drain, 1,
        "drain fallback delta"
    );
    assert_eq!(summary.read_inline_fallback_busy, 2, "busy fallback delta");
    assert_eq!(summary.read_inline_fallback_ring, 0, "ring fallback delta");
    assert_eq!(
        summary.read_inline_fallback_grant, 5,
        "grant fallback delta"
    );
    assert_eq!(
        summary.read_inline_fallback_credit, 0,
        "credit fallback delta"
    );
    assert_eq!(
        summary.read_inline_fallback_paused, 2,
        "paused fallback delta"
    );
    assert_eq!(
        summary.read_inline_fallback_coalesced, 0,
        "coalesced fallback delta"
    );
    assert_eq!(
        summary.read_inline_fallbacks, 10,
        "the total is the sum of the seven per-reason deltas"
    );
}
