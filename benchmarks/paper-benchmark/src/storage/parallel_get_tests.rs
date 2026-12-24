use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::ThreadId;

fn keys(count: u8) -> Vec<Vec<u8>> {
    (0..count).map(|index| vec![index]).collect()
}

/// Returns the key as its value; keys divisible by 5 are missing.
fn echo(key: &[u8]) -> Option<Bytes> {
    (!key[0].is_multiple_of(5)).then(|| Bytes::from(key.to_vec()))
}

#[test]
fn values_come_back_in_key_order_with_missing_keys() {
    let readers = ParallelGet::new(echo, 2, 4);
    // Fewer keys than helpers, an uneven split and an exact split.
    for count in [0, 1, 3, 16, 17] {
        let keys = keys(count);
        let expected: Vec<_> = keys.iter().map(|key| echo(key)).collect();
        assert_eq!(readers.get_many(&keys), expected, "{count} keys");
    }
}

#[test]
fn the_keys_of_one_call_are_read_by_several_threads_at_once() {
    let inside = Arc::new(AtomicUsize::new(0));
    let get = move |key: &[u8]| {
        inside.fetch_add(1, Ordering::SeqCst);
        let started = std::time::Instant::now();
        // Ends only when all four reads are in flight together.
        while inside.load(Ordering::SeqCst) < 4 {
            assert!(started.elapsed().as_secs() < 30, "the reads run one by one");
            std::thread::yield_now();
        }
        echo(key)
    };
    let readers = ParallelGet::new(get, 1, 4);
    assert_eq!(readers.get_many(&keys(4)).len(), 4);
}

#[test]
fn a_panic_of_a_helper_reaches_the_caller() {
    let caller: Arc<Mutex<Option<ThreadId>>> = Arc::default();
    let seen = Arc::clone(&caller);
    let get = move |key: &[u8]| {
        if *seen.lock().unwrap() != Some(std::thread::current().id()) {
            panic!("read of key {} failed", key[0]);
        }
        echo(key)
    };
    *caller.lock().unwrap() = Some(std::thread::current().id());
    let readers = ParallelGet::new(get, 1, 2);
    let panic = std::panic::catch_unwind(AssertUnwindSafe(|| readers.get_many(&keys(2))))
        .expect_err("the helper's read panics");
    assert_eq!(
        panic.downcast_ref::<String>().map(String::as_str),
        Some("read of key 1 failed")
    );
}

#[test]
fn dropping_joins_every_helper() {
    let alive = Arc::new(());
    let held = Arc::clone(&alive);
    let readers = ParallelGet::new(
        move |key: &[u8]| {
            let _held = &held;
            echo(key)
        },
        3,
        4,
    );
    readers.get_many(&keys(8));
    drop(readers);
    assert_eq!(Arc::strong_count(&alive), 1);
}

#[test]
fn more_callers_than_groups_still_get_their_own_values() {
    let readers = ParallelGet::new(echo, 2, 3);
    std::thread::scope(|scope| {
        for caller in 0..6u8 {
            let readers = &readers;
            scope.spawn(move || {
                for _ in 0..200 {
                    let keys: Vec<_> = (caller..caller + 7).map(|index| vec![index]).collect();
                    let expected: Vec<_> = keys.iter().map(|key| echo(key)).collect();
                    assert_eq!(readers.get_many(&keys), expected);
                }
            });
        }
    });
}
