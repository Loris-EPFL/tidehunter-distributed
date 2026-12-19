use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn zero_interval_disables_the_reporter() {
    assert!(
        MemoryGaugeReporter::start(0, || {}).is_none(),
        "a zero memory-gauge interval must not spawn a reporter thread"
    );
}

#[test]
fn stop_joins_the_reporter_without_waiting_for_the_interval() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_clone = Arc::clone(&calls);
    let mut reporter = MemoryGaugeReporter::start(1, move || {
        calls_clone.fetch_add(1, Ordering::Relaxed);
    })
    .expect("a positive interval starts a reporter");
    reporter.stop();
    assert_eq!(
        calls.load(Ordering::Relaxed),
        0,
        "stopping before the interval skips the walk"
    );
}
