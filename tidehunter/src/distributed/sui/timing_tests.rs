use super::*;

#[test]
fn acquisition_span_completes_before_guard_is_released() {
    let stage = Stage::default();
    let mutex = parking_lot::Mutex::new(());
    let guard = stage.measure(|| mutex.lock());
    assert_eq!(stage.calls.load(Ordering::Relaxed), 1);
    assert_eq!(stage.errors.load(Ordering::Relaxed), 0);
    assert!(mutex.try_lock().is_none());
    drop(guard);
    assert_eq!(stage.calls.load(Ordering::Relaxed), 1);
}

#[test]
fn failed_and_unwinding_stage_spans_are_not_lost() {
    let stage = Stage::default();
    assert_eq!(stage.run(|| Err::<(), _>("rejected")), Err("rejected"));
    assert_eq!(stage.calls.load(Ordering::Relaxed), 1);
    assert_eq!(stage.errors.load(Ordering::Relaxed), 1);
    let unwind = std::panic::catch_unwind(|| stage.measure(|| panic!("failed operation")));
    assert!(unwind.is_err());
    assert_eq!(stage.calls.load(Ordering::Relaxed), 2);
    assert_eq!(stage.errors.load(Ordering::Relaxed), 2);
    stage.run(|| Ok::<_, ()>(())).unwrap();
    assert_eq!(stage.calls.load(Ordering::Relaxed), 3);
    assert_eq!(stage.errors.load(Ordering::Relaxed), 2);
}


