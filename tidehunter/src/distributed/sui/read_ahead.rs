//! A few process-wide threads that make an iterator's next page read while its
//! caller consumes the buffered one. A job is taken only when a thread is free
//! for it, so a scan never waits behind another scan's read.

use parking_lot::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, LazyLock};
use std::thread;

/// Threads, each blocked for at most one page read at a time.
const THREADS: usize = 8;

type Job = Box<dyn FnOnce() + Send>;

struct Pool {
    jobs: SyncSender<Job>,
    /// Threads without a job. It only admits jobs; the channel hands them over,
    /// so `Relaxed` is enough.
    free: Arc<AtomicUsize>,
}

static POOL: LazyLock<Pool> = LazyLock::new(start);

fn start() -> Pool {
    // Room for one job per thread: an admitted job never blocks its sender.
    let (jobs, receiver) = mpsc::sync_channel::<Job>(THREADS);
    let receiver = Arc::new(Mutex::new(receiver));
    let free = Arc::new(AtomicUsize::new(0));
    for _ in 0..THREADS {
        let receiver = Arc::clone(&receiver);
        let done = Arc::clone(&free);
        let spawned = thread::Builder::new()
            .name("wal-iter-ahead".into())
            .spawn(move || {
                loop {
                    // The guard drops with this statement, so another thread
                    // receives while this one runs its job.
                    let job = receiver.lock().recv();
                    let Ok(job) = job else { break };
                    job();
                    done.fetch_add(1, Ordering::Relaxed);
                }
            });
        // A thread that cannot start leaves fewer; with none, each page is read
        // when the caller reaches it.
        if spawned.is_ok() {
            free.fetch_add(1, Ordering::Relaxed);
        }
    }
    Pool { jobs, free }
}

/// Run `job` on a free thread; `false` when every thread has a job.
pub(super) fn try_run(job: impl FnOnce() + Send + 'static) -> bool {
    let pool = &*POOL;
    pool.free
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |free| {
            free.checked_sub(1)
        })
        .is_ok()
        && pool.jobs.try_send(Box::new(job)).is_ok()
}
