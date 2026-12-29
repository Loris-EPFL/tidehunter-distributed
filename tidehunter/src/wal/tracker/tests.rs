use super::*;
use crate::WalLayout;
use crate::wal_allocator::WalAllocator;
use std::thread;
use std::time::Duration;

#[test]
fn test_tracker_state() {
    let mut state = WalTrackerState::new_empty(LastProcessed::new(0));
    let layout = WalLayout::new_simple(32);
    let allocator = WalAllocator::new(layout, 0);
    let a = allocator.allocate(12);
    let b = allocator.allocate(6);
    assert!(b.need_skip_marker().is_none());
    let c = allocator.allocate(17);
    assert!(c.need_skip_marker().is_some());

    state.add_processed(a.clone(), |_| {});
    assert!(state.last_processed.is_processed(&a));
    assert!(!state.last_processed.is_processed(&b));
    assert!(!state.last_processed.is_processed(&c));

    state.add_processed(b.clone(), |_| {});
    assert!(state.last_processed.is_processed(&a));
    assert!(state.last_processed.is_processed(&b));
    assert!(!state.last_processed.is_processed(&c));

    state.add_processed(c.clone(), |_| {});
    assert!(state.last_processed.is_processed(&a));
    assert!(state.last_processed.is_processed(&b));
    assert!(state.last_processed.is_processed(&c));

    assert_eq!(state.last_processed.as_u64(), c.next_position());
    assert!(state.pending.is_empty());

    let mut state = WalTrackerState::new_empty(LastProcessed::new(0));
    state.add_processed(b.clone(), |_| {});
    assert_eq!(state.last_processed.as_u64(), 0);
    state.add_processed(a.clone(), |_| {});
    assert_eq!(state.last_processed.as_u64(), b.next_position());
    state.add_processed(c.clone(), |_| {});
    assert_eq!(state.last_processed.as_u64(), c.next_position());
    assert!(state.pending.is_empty());

    let mut state = WalTrackerState::new_empty(LastProcessed::new(0));
    state.add_processed(c.clone(), |_| {});
    assert_eq!(state.last_processed.as_u64(), 0);
    state.add_processed(b.clone(), |_| {});
    assert_eq!(state.last_processed.as_u64(), 0);
    state.add_processed(a.clone(), |_| {});
    assert_eq!(state.last_processed.as_u64(), c.next_position());
    assert!(state.pending.is_empty());
}

#[test]
fn test_multiple_guards_ordering() {
    let layout = WalLayout::new_simple(32);
    let allocator = WalAllocator::new(layout.clone(), 0);
    let a = allocator.allocate(8);
    let b = allocator.allocate(9);
    let c = allocator.allocate(10);

    let test = |tracker: WalTracker,
                guard1: WalGuardMaker,
                guard2: WalGuardMaker,
                guard3: WalGuardMaker| {
        drop(guard3);
        assert_eq!(tracker.last_processed().as_u64(), 0);

        drop(guard1);
        // A barrier queues behind the still-held allocations. Observe the
        // asynchronous prefix with a bound instead of assuming a 10 ms wake.
        for _ in 0..500 {
            if tracker.last_processed().as_u64() == a.next_position() {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(tracker.last_processed().as_u64(), a.next_position());

        drop(guard2);
        tracker.barrier();
        assert_eq!(tracker.last_processed().as_u64(), c.next_position());
    };

    // Test when messages are sent to tracker in order positions are allocated
    let tracker = WalTracker::start(
        layout.clone(),
        WalMapper::new_unstarted().0,
        LastProcessed::new(0),
        Metrics::new(),
        #[cfg(feature = "experimental-distributed")]
        Arc::default(),
        SharedLastProcessed::default(),
    );
    let guard1 = tracker.allocated(a.clone());
    let guard2 = tracker.allocated(b.clone());
    let guard3 = tracker.allocated(c.clone());
    test(tracker, guard1, guard2, guard3);

    // Test tracker when messages are sent to tracker in different order
    let tracker = WalTracker::start(
        layout.clone(),
        WalMapper::new_unstarted().0,
        LastProcessed::new(0),
        Metrics::new(),
        #[cfg(feature = "experimental-distributed")]
        Arc::default(),
        SharedLastProcessed::default(),
    );
    let guard1 = tracker.allocated(a.clone());
    let guard3 = tracker.allocated(c.clone());
    let guard2 = tracker.allocated(b.clone());
    test(tracker, guard1, guard2, guard3);

    let tracker = WalTracker::start(
        layout.clone(),
        WalMapper::new_unstarted().0,
        LastProcessed::new(0),
        Metrics::new(),
        #[cfg(feature = "experimental-distributed")]
        Arc::default(),
        SharedLastProcessed::default(),
    );
    let guard3 = tracker.allocated(c.clone());
    let guard2 = tracker.allocated(b.clone());
    let guard1 = tracker.allocated(a.clone());

    drop(guard3);
    assert_eq!(tracker.last_processed().as_u64(), 0);

    drop(guard1);
    // Even thought guard1 is dropped, because guard2
    // is sent before guard1, it blocks the tracker thread, and a message is not processed
    assert_eq!(tracker.last_processed().as_u64(), 0);

    drop(guard2);
    tracker.barrier();
    // When all guards blocked the state is correct
    assert_eq!(tracker.last_processed().as_u64(), c.next_position());
}

#[test]
fn test_no_latch_external_tracks_internal() {
    let layout = WalLayout::new_simple(32);
    let allocator = WalAllocator::new(layout.clone(), 0);
    let a = allocator.allocate(8);
    let b = allocator.allocate(9);

    let tracker = WalTracker::start(
        layout.clone(),
        WalMapper::new_unstarted().0,
        LastProcessed::new(0),
        Metrics::new(),
        #[cfg(feature = "experimental-distributed")]
        Arc::default(),
        SharedLastProcessed::default(),
    );
    assert_eq!(tracker.last_processed().as_u64(), 0);

    drop(tracker.allocated(a.clone()));
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), a.next_position());

    drop(tracker.allocated(b.clone()));
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), b.next_position());
}

#[test]
fn test_latch_pins_external_last_processed() {
    let layout = WalLayout::new_simple(32);
    let allocator = WalAllocator::new(layout.clone(), 0);
    let a = allocator.allocate(8);
    let b = allocator.allocate(9);
    let c = allocator.allocate(10);

    let tracker = WalTracker::start(
        layout.clone(),
        WalMapper::new_unstarted().0,
        LastProcessed::new(0),
        Metrics::new(),
        #[cfg(feature = "experimental-distributed")]
        Arc::default(),
        SharedLastProcessed::default(),
    );

    // Process `a`: internal and external advance to a.next_position().
    drop(tracker.allocated(a.clone()));
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), a.next_position());

    // Take a latch: it captures the current internal last_processed.
    let latch = tracker.latch();
    assert_eq!(latch.position().as_u64(), a.next_position());
    assert_eq!(tracker.last_processed().as_u64(), a.next_position());

    // Process `b` and `c`: internal advances, but external is pinned by the latch.
    drop(tracker.allocated(b.clone()));
    drop(tracker.allocated(c.clone()));
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), a.next_position());

    // Release the latch: external catches up to the internal value.
    tracker.release_latch(latch);
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), c.next_position());
}

#[test]
fn test_multiple_latches() {
    let layout = WalLayout::new_simple(32);
    let allocator = WalAllocator::new(layout.clone(), 0);
    let a = allocator.allocate(8);
    let b = allocator.allocate(9);
    let c = allocator.allocate(10);

    let tracker = WalTracker::start(
        layout.clone(),
        WalMapper::new_unstarted().0,
        LastProcessed::new(0),
        Metrics::new(),
        #[cfg(feature = "experimental-distributed")]
        Arc::default(),
        SharedLastProcessed::default(),
    );

    // internal -> a.next_position(); take the older latch l0 here.
    drop(tracker.allocated(a.clone()));
    tracker.barrier();
    let l0 = tracker.latch();
    assert_eq!(l0.position().as_u64(), a.next_position());

    // internal -> b.next_position(); external pinned at l0's position.
    drop(tracker.allocated(b.clone()));
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), a.next_position());

    // Take the newer latch l1 at b.next_position(); external still pinned at l0.
    let l1 = tracker.latch();
    assert_eq!(l1.position().as_u64(), b.next_position());
    assert_eq!(tracker.last_processed().as_u64(), a.next_position());

    // internal -> c.next_position(); external still pinned at l0.
    drop(tracker.allocated(c.clone()));
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), a.next_position());

    // Release the older latch: external moves to min(internal, l1.position).
    tracker.release_latch(l0);
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), b.next_position());

    // Release the last latch: external catches up to internal.
    tracker.release_latch(l1);
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), c.next_position());
}

#[test]
fn test_latch_waits_for_prior_positions() {
    use std::sync::atomic::AtomicBool;

    let layout = WalLayout::new_simple(32);
    let allocator = WalAllocator::new(layout.clone(), 0);
    let a = allocator.allocate(8);
    let b = allocator.allocate(9);
    let c = allocator.allocate(10);

    let tracker = WalTracker::start(
        layout.clone(),
        WalMapper::new_unstarted().0,
        LastProcessed::new(0),
        Metrics::new(),
        #[cfg(feature = "experimental-distributed")]
        Arc::default(),
        SharedLastProcessed::default(),
    );

    // Process `a`, then deliver `c` out of order so it sits in `pending`
    // with a hole at `b`. The received frontier is now `c.next_position()`
    // but last_processed is only `a.next_position()`.
    drop(tracker.allocated(a.clone()));
    tracker.barrier();
    drop(tracker.allocated(c.clone()));
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), a.next_position());

    let done = Arc::new(AtomicBool::new(false));
    std::thread::scope(|s| {
        let thread_done = done.clone();
        let tracker = &tracker;
        let handle = s.spawn(move || {
            // Blocks until the hole at `b` is filled and last_processed
            // reaches the captured frontier (c.next_position()).
            let latch = tracker.latch();
            thread_done.store(true, Ordering::SeqCst);
            let position = latch.position().as_u64();
            tracker.release_latch(latch);
            position
        });

        // The latch request is now deferred: the hole at `b` is not filled,
        // so the call must not have returned.
        thread::sleep(Duration::from_millis(50));
        assert!(
            !done.load(Ordering::SeqCst),
            "latch returned before the hole below its frontier was filled"
        );

        // Fill the hole: `b` drains `b` and `c`, last_processed reaches the
        // frontier, and the deferred latch request is answered.
        drop(tracker.allocated(b.clone()));
        tracker.barrier();

        let position = handle.join().unwrap();
        assert!(done.load(Ordering::SeqCst));
        assert_eq!(position, c.next_position());
    });
}

#[test]
fn test_wait_processed_waits_for_prior_positions() {
    use std::sync::atomic::AtomicBool;

    let layout = WalLayout::new_simple(32);
    let allocator = WalAllocator::new(layout.clone(), 0);
    let a = allocator.allocate(8);
    let b = allocator.allocate(9);
    let c = allocator.allocate(10);

    let tracker = WalTracker::start(
        layout.clone(),
        WalMapper::new_unstarted().0,
        LastProcessed::new(0),
        Metrics::new(),
        #[cfg(feature = "experimental-distributed")]
        Arc::default(),
        SharedLastProcessed::default(),
    );

    // Nothing is in flight: the wait returns at once.
    drop(tracker.allocated(a.clone()));
    tracker.wait_processed();
    assert_eq!(tracker.last_processed().as_u64(), a.next_position());

    // Deliver `c` out of order so it sits in `pending` with a hole at
    // `b`: the received frontier is `c.next_position()` while
    // last_processed is only `a.next_position()`.
    drop(tracker.allocated(c.clone()));
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), a.next_position());

    let done = Arc::new(AtomicBool::new(false));
    std::thread::scope(|s| {
        let thread_done = done.clone();
        let tracker = &tracker;
        let handle = s.spawn(move || {
            // Blocks until the hole at `b` is filled and last_processed
            // reaches the received frontier.
            tracker.wait_processed();
            thread_done.store(true, Ordering::SeqCst);
        });

        // The hook counts the request once it is queued, and a barrier
        // queued behind it returns once the tracker has dequeued and
        // deferred it: the wait must not have returned by then.
        while tracker.wait_requests_sent() < 2 {
            thread::sleep(Duration::from_millis(1));
        }
        tracker.barrier();
        assert!(
            !done.load(Ordering::SeqCst),
            "wait returned before the hole below the frontier was filled"
        );

        drop(tracker.allocated(b.clone()));
        handle.join().unwrap();
        assert!(done.load(Ordering::SeqCst));
    });

    // The wait pinned nothing: the external value caught up with the
    // internal one.
    tracker.barrier();
    assert_eq!(tracker.last_processed().as_u64(), c.next_position());
}
