use super::*;

#[test]
fn leased_worker_waits_sum_across_producers() {
    let metrics = LiveNvmeMetrics::new();
    let first = metrics.register().unwrap();
    let second = metrics.register().unwrap();
    first.record_leased_worker_wait(false);
    first.record_leased_worker_wait(true);
    second.record_leased_worker_wait(true);
    first.record_leased_worker_wait_polls(4);
    second.record_leased_worker_wait_polls(3);
    let counts = metrics.snapshot().counts;
    assert_eq!(counts.leased_worker_waits, 3);
    assert_eq!(counts.leased_worker_wait_timeouts, 2);
    assert_eq!(
        counts.leased_worker_wait_polls, 7,
        "poll slices sum across producers"
    );
}

/// The leased put stage budget is shared by every producer and disarms at its
/// limit: exactly `limit` puts are sampled, whatever the concurrency, and a
/// spent budget costs one relaxed load per check and no clock. The token that
/// the caller takes here travels with the put's batch to its frame.
#[test]
fn the_write_stage_budget_is_shared_and_disarms_at_its_limit() {
    let metrics = LiveNvmeMetrics::new();
    let caller = metrics.register().unwrap();
    let worker = metrics.register().unwrap();
    assert!(
        !caller.select_write_stage(),
        "a disarmed budget selects nothing"
    );
    metrics.arm_write_stages(2);
    assert!(worker.select_write_stage(), "the budget is shared");
    assert!(caller.select_write_stage(), "the second put is sampled");
    assert!(
        !worker.select_write_stage(),
        "the budget spends exactly its limit, so concurrent callers cannot overshoot"
    );
    metrics.arm_write_stages(3);
    assert!(caller.select_write_stage(), "re-arming opens the budget");
    metrics.arm_write_stages(0);
    assert!(
        !caller.select_write_stage(),
        "arming with zero disarms the budget"
    );
}
