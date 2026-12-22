use super::*;
use crate::distributed::nvmeof::LiveTargetStats;
use crate::distributed::nvmeof::live_metrics::{LiveFenceEvidence, LiveTimingStage};
#[test]
fn scrape_aggregates_counters_and_latest_nonfixture_fence() {
    let metrics = LiveNvmeMetrics::new();
    let producer = metrics.register().unwrap();
    producer.record_timing(LiveTimingStage::Completion, 2_000_000_000, 2);
    producer.record_leased_frame(4096, 2);
    producer.record_leased_frame_evidence(1000, 800, 5, 2, Some(1000));
    producer.record_leased_worker_wait(false);
    producer.record_leased_worker_wait(true);
    producer.record_leased_worker_spin_hit();
    producer.record_leased_worker_spin_skip();
    producer.record_leased_worker_wait_polls(3);
    producer.record_leased_flush(3, 12_288);
    producer.record_leased_flush_completion(2_000_000_000);
    producer.record_leased_packed_page_deferrals(2, 3_000_000_000);
    producer.record_leased_packed_page_overlap_waits(1, 1_000_000_000);
    producer.record_read_lane_pin_failure();
    producer.record_native_fence_reresolve();
    producer.record_native_fence_reresolve();
    producer.record_native_insert_hold(3_000_000_000);
    producer.record_native_insert_park_start();
    producer.record_native_insert_park_wait(2_000_000_000);
    producer.record_native_ack_wait_avoided();
    producer.record_native_ack_wait_avoided();
    producer.record_native_ack_wait_avoided();
    producer.record_leased_skip();
    producer.record_extent_lease();
    producer.record_adoption(false);
    producer.record_adoption(true);
    producer.record_fua_write();
    producer.record_terminal_write_outcomes(1, 2, 2048);
    producer.record_timing(LiveTimingStage::LeasedWrite, 1_000_000_000, 1);
    for (stage, ns, samples) in [
        (LiveTimingStage::LeasedPutAdmission, 7_000_000_000, 4),
        (LiveTimingStage::LeasedPutEncode, 8_000_000_000, 5),
        (LiveTimingStage::LeasedPutSubmit, 9_000_000_000, 6),
        (LiveTimingStage::LeasedPutCompletion, 9_000_000_000, 6),
        (LiveTimingStage::LeasedPutAck, 10_000_000_000, 7),
        (LiveTimingStage::LeasedPutReadableOwn, 11_000_000_000, 8),
        (LiveTimingStage::LeasedPutReadablePrefix, 12_000_000_000, 9),
    ] {
        producer.record_timing(stage, ns, samples);
    }
    producer.record_timing(LiveTimingStage::ExtentSwitch, 3_000_000_000, 1);
    producer.record_timing(LiveTimingStage::AdoptionAsync, 4_000_000_000, 2);
    producer.record_timing(LiveTimingStage::AdoptionSettle, 6_000_000_000, 3);
    producer.record_adoption_history_full_settle();
    producer.record_resume_attempt();
    producer.record_resume_attempt();
    producer.record_resume_rewrite(3);
    producer.record_resume_refused();
    producer.record_resume_failed_step(1);
    producer.record_resume_failed_step(3);
    producer.record_lease_profile(crate::distributed::tcp::LeaseProfile {
        reserve_ns: 1_000_000_000,
        namespace_sync_ns: 2_000_000_000,
        publish_ns: 3_000_000_000,
    });
    producer.record_adopt_profile(crate::distributed::tcp::AdoptProfile {
        frames: 2,
        adopt_ns: 5_000_000_000,
        close_scan_ns: 4_000_000_000,
        close_scan_bytes: 4096,
    });
    use crate::distributed::nvmeof::live_metrics::LiveWriteFailure;
    for outcome in [
        LiveWriteFailure::Failed,
        LiveWriteFailure::Short,
        LiveWriteFailure::TimedOut,
        LiveWriteFailure::Full,
    ] {
        producer.record_leased_write_failure(outcome);
    }
    for (partition, drains, fixture) in [(2, 1, false), (2, 3, false), (3, 9, true)] {
        metrics.record_fence(LiveFenceEvidence {
            partition,
            authority_epoch: 1,
            target: LiveTargetStats {
                fixture_only: fixture,
                disable_drain_successes: drains,
                write_protect_successes: drains,
                ..Default::default()
            },
        });
    }
    let registry = prometheus::Registry::new();
    register(&registry, metrics).unwrap();
    let families = registry.gather();
    let counter = |name: &str| {
        families.iter().find(|f| f.name() == name).unwrap().metric[0]
            .counter
            .as_ref()
            .unwrap()
            .value()
    };
    assert_eq!(counter("tidehunter_nvmeof_live_cq_seconds_total"), 2.0);
    for (name, expected) in [
        ("leased_worker_waits_total", 2.0),
        ("leased_worker_wait_timeouts_total", 1.0),
        ("leased_worker_spin_hits_total", 1.0),
        ("leased_worker_spin_skips_total", 1.0),
        ("leased_worker_wait_polls_total", 3.0),
        ("leased_put_admission_seconds_total", 7.0),
        ("leased_put_admission_samples_total", 4.0),
        ("leased_put_encode_seconds_total", 8.0),
        ("leased_put_encode_samples_total", 5.0),
        ("leased_put_submit_seconds_total", 9.0),
        ("leased_put_submit_samples_total", 6.0),
        ("leased_put_completion_seconds_total", 9.0),
        ("leased_put_completion_samples_total", 6.0),
        ("leased_put_ack_seconds_total", 10.0),
        ("leased_put_ack_samples_total", 7.0),
        ("leased_put_readable_own_seconds_total", 11.0),
        ("leased_put_readable_own_samples_total", 8.0),
        ("leased_put_readable_prefix_seconds_total", 12.0),
        ("leased_put_readable_prefix_samples_total", 9.0),
        ("leased_flushes_total", 1.0),
        ("leased_flush_seconds_total", 2.0),
        ("leased_flush_samples_total", 1.0),
        ("leased_flush_covered_frames_total", 3.0),
        ("leased_flush_bytes_total", 12288.0),
        ("leased_packed_page_deferrals_total", 2.0),
        ("leased_packed_page_deferral_seconds_total", 3.0),
        ("leased_packed_page_overlap_waits_total", 1.0),
        ("leased_packed_page_overlap_wait_seconds_total", 1.0),
        ("read_lane_pin_failures_total", 1.0),
        ("adoption_async_seconds_total", 4.0),
        ("adoption_async_samples_total", 2.0),
        ("adoption_settle_seconds_total", 6.0),
        ("adoption_settle_samples_total", 3.0),
        ("adoption_history_full_settles_total", 1.0),
        ("resume_attempts_total", 2.0),
        ("resume_rewrites_total", 1.0),
        ("resume_frames_total", 3.0),
        ("resume_refused_total", 1.0),
        ("resume_failed_step_session_total", 1.0),
        ("resume_failed_step_probe_total", 1.0),
        ("lease_reserve_seconds_total", 1.0),
        ("lease_namespace_sync_seconds_total", 2.0),
        ("lease_publish_seconds_total", 3.0),
        ("lease_profile_samples_total", 1.0),
        ("native_fence_reresolves_total", 2.0),
        ("native_insert_hold_seconds_total", 3.0),
        ("native_insert_hold_samples_total", 1.0),
        ("native_insert_park_seconds_total", 2.0),
        ("native_insert_park_samples_total", 1.0),
        ("native_ack_waits_avoided_total", 3.0),
        ("adopt_owner_seconds_total", 5.0),
        ("adopt_close_scan_seconds_total", 4.0),
        ("adopt_close_scan_bytes_total", 4096.0),
        ("adopt_profile_samples_total", 1.0),
        ("extent_preleases_total", 0.0),
        ("extent_switch_waits_total", 0.0),
    ] {
        assert_eq!(counter(&format!("tidehunter_nvmeof_live_{name}")), expected);
    }
    assert_eq!(counter("tidehunter_nvmeof_live_leased_frames_total"), 1.0);
    assert_eq!(counter("tidehunter_nvmeof_live_leased_bytes_total"), 4096.0);
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_frame_batches_total"),
        2.0
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_frame_encoded_bytes_total"),
        1000.0
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_payload_bytes_total"),
        800.0
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_frame_members_5_8_total"),
        1.0,
        "one frame carries 5 members"
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_frame_members_1_total"),
        0.0,
        "no frame carries one member"
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_frame_batches_2_total"),
        1.0,
        "one frame carries two batches"
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_frame_last_block_513_1024_total"),
        1.0,
        "a 1000-byte frame fills the 513-1024 bucket"
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_frame_last_block_exact_total"),
        0.0,
        "no frame fills a whole multiple of the block"
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_skip_markers_total"),
        1.0
    );
    assert_eq!(counter("tidehunter_nvmeof_live_extents_leased_total"), 1.0);
    assert_eq!(
        counter("tidehunter_nvmeof_live_adoption_async_exchanges_total"),
        1.0
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_adoption_sync_exchanges_total"),
        1.0
    );
    assert_eq!(counter("tidehunter_nvmeof_live_fua_writes_total"), 1.0);
    assert_eq!(
        counter("tidehunter_nvmeof_live_failed_write_ops_total"),
        1.0
    );
    assert_eq!(counter("tidehunter_nvmeof_live_short_write_ops_total"), 2.0);
    assert_eq!(
        counter("tidehunter_nvmeof_live_short_write_bytes_total"),
        2048.0
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_write_seconds_total"),
        1.0
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_leased_write_samples_total"),
        1.0
    );
    for name in ["failed", "short", "timed_out", "full"] {
        assert_eq!(
            counter(&format!(
                "tidehunter_nvmeof_live_leased_{name}_writes_total"
            )),
            1.0
        );
    }
    assert_eq!(
        counter("tidehunter_nvmeof_live_extent_switch_seconds_total"),
        3.0
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_target_disable_drain_total"),
        3.0
    );
    assert_eq!(
        counter("tidehunter_nvmeof_live_target_write_protect_total"),
        3.0
    );
}

/// The opt-in hand-off spins export both outcomes: every row exists at zero
/// before a cell opts in, and each accessor moves only its own row.
#[test]
fn handoff_spin_rows_export_hit_and_skip() {
    let metrics = LiveNvmeMetrics::new();
    let producer = metrics.register().unwrap();
    let registry = prometheus::Registry::new();
    register(&registry, metrics.clone()).unwrap();
    let names = [
        "leased_inbox_spin_hits_total",
        "leased_inbox_spin_skips_total",
        "leased_ack_spin_hits_total",
        "leased_ack_spin_skips_total",
    ];
    {
        let families = registry.gather();
        let counter = |name: &str| {
            let full = format!("tidehunter_nvmeof_live_{name}");
            families
                .iter()
                .find(|family| family.name() == full)
                .unwrap_or_else(|| panic!("{name} is exported"))
                .metric[0]
                .counter
                .as_ref()
                .unwrap()
                .value()
        };
        for name in names {
            assert_eq!(counter(name), 0.0, "{name} exists at zero without opt-in");
        }
    }
    producer.record_leased_inbox_spin_hit();
    producer.record_leased_inbox_spin_hit();
    producer.record_leased_inbox_spin_skip();
    producer.record_leased_ack_spin_hit();
    producer.record_leased_ack_spin_skip();
    producer.record_leased_ack_spin_skip();
    let families = registry.gather();
    let counter = |name: &str| {
        let full = format!("tidehunter_nvmeof_live_{name}");
        families
            .iter()
            .find(|family| family.name() == full)
            .unwrap_or_else(|| panic!("{name} is exported"))
            .metric[0]
            .counter
            .as_ref()
            .unwrap()
            .value()
    };
    for (name, expected) in [
        (names[0], 2.0),
        (names[1], 1.0),
        (names[2], 1.0),
        (names[3], 2.0),
    ] {
        assert_eq!(
            counter(name),
            expected,
            "{name} counts its own outcome only"
        );
    }
}
