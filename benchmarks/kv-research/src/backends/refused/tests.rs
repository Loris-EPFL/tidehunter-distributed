use super::*;

#[tokio::test]
async fn a_refused_call_waits_until_its_limit_and_every_wait_is_counted() {
    let refusals = Refusals::default();
    let limit = Duration::from_millis(40);
    let started = Instant::now();
    let mut call = refusals.call(limit);
    let mut waits = 0;
    while call.wait().await {
        waits += 1;
    }
    assert!(started.elapsed() >= limit);
    let counts = refusals.counts();
    assert_eq!(counts.retries, waits);
    assert!(waits > 1);
    assert!(counts.waited_ns <= limit.as_nanos() as u64);
}

#[tokio::test]
async fn a_call_without_time_left_is_not_retried() {
    let refusals = Refusals::default();
    assert!(!refusals.call(Duration::ZERO).wait().await);
    assert_eq!(refusals.counts().retries, 0);
}
