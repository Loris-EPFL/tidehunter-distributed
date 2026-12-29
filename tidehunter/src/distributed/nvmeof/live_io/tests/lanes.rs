//! The return lane and the write pool without a ring, so that Miri can run them.

use super::*;

/// Both are shared between the queue's thread and every thread that drops a
/// slice or a buffer.
#[test]
fn blocks_and_buffers_dropped_on_other_threads_return_within_their_bounds() {
    const THREADS: usize = 3;
    let len = Buffer::new(64, 64).data.len();
    let (sender, returns) = mpsc::sync_channel(THREADS);
    let lane = ReturnLane {
        sender,
        queued_bytes: AtomicUsize::new(0),
        max_bytes: 2 * len,
    };
    let mut pool = WritePool::new(THREADS, 64, 0);
    pool.configure(THREADS, 64).unwrap();
    let drain = || {
        while let Ok(buffer) = returns.try_recv() {
            let queued = lane
                .queued_bytes
                .fetch_sub(buffer.data.len(), Ordering::Relaxed);
            assert!((buffer.data.len()..=2 * len).contains(&queued));
        }
    };
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                lane.give_back(Buffer::new(64, 64));
                let mut buffer = pool.acquire(64).unwrap();
                buffer.slice_mut().fill(1);
                pool.release(buffer);
            });
        }
        drain();
    });
    drain();
    assert_eq!(lane.queued_bytes.load(Ordering::Relaxed), 0);
    assert!((1..=THREADS).contains(&pool.created_buffers()));
    assert_eq!(pool.free_buffers(), pool.created_buffers());
}
