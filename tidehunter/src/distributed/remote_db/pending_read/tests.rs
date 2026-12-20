use super::*;

#[cfg(test)]
#[test]
fn live_read_lane_pin_failure_is_counted_without_failing_the_read() {
    let metrics = crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics::new();
    let counters = metrics.register().unwrap();
    pin_live_read_lane(Some(ReadLanePlacement {
        cpu: None,
        counters: Some(counters),
    }));
    assert_eq!(metrics.snapshot().counts.read_lane_pin_failures, 1);
}
