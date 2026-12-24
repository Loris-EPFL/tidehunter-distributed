//! A multi-get made of single-key reads that run in parallel.
//!
//! Each caller takes one group of helper threads for the length of its call, so
//! callers share nothing and no thread is created inside a timed call. A group
//! has `width - 1` helpers; the caller reads the first part itself.

use minibytes::Bytes;
use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::thread::{self, JoinHandle};

type Values = Vec<Option<Bytes>>;
type Reply = Result<Values, Box<dyn Any + Send>>;
/// The single-key read of the store, shared by the helpers and the callers.
type Get = Arc<dyn Fn(&[u8]) -> Option<Bytes> + Send + Sync>;

/// Both channels have capacity 1. A group serves one call at a time and a call
/// sends each helper at most one part, so no send ever waits. Dropping `keys`
/// ends the helper.
struct Helper {
    keys: Option<SyncSender<Vec<Vec<u8>>>>,
    values: Receiver<Reply>,
    thread: Option<JoinHandle<()>>,
}

impl Helper {
    fn spawn(get: Get) -> Self {
        let (keys, requests) = sync_channel::<Vec<Vec<u8>>>(1);
        let (replies, values) = sync_channel(1);
        let thread = thread::Builder::new()
            .name("multi-get".to_string())
            .spawn(move || {
                for part in requests {
                    // A panic goes back to the caller, which panics with it.
                    let read = panic::catch_unwind(AssertUnwindSafe(|| {
                        part.iter().map(|key| get(key)).collect()
                    }));
                    if replies.send(read).is_err() {
                        return;
                    }
                }
            })
            .expect("spawn a multi-get helper");
        Self {
            keys: Some(keys),
            values,
            thread: Some(thread),
        }
    }
}

impl Drop for Helper {
    fn drop(&mut self) {
        // The channel closes first, otherwise the join never returns.
        self.keys = None;
        if let Some(thread) = self.thread.take() {
            // A panic of a read was already handed to its caller.
            let _ = thread.join();
        }
    }
}

pub struct ParallelGet {
    get: Get,
    groups: Vec<Mutex<Vec<Helper>>>,
}

impl ParallelGet {
    /// `callers` groups of `width - 1` helpers each.
    pub fn new(
        get: impl Fn(&[u8]) -> Option<Bytes> + Send + Sync + 'static,
        callers: usize,
        width: usize,
    ) -> Self {
        assert!(callers > 0 && width > 1, "a parallel get needs helpers");
        let get: Get = Arc::new(get);
        let groups = (0..callers)
            .map(|_| Mutex::new((1..width).map(|_| Helper::spawn(get.clone())).collect()))
            .collect();
        Self { get, groups }
    }

    /// The values of `keys`, in the order of the keys.
    pub fn get_many(&self, keys: &[Vec<u8>]) -> Values {
        let group = self.group();
        let part = keys.len().div_ceil(group.len() + 1).max(1);
        let mut parts = keys.chunks(part);
        let own = parts.next().unwrap_or_default();
        let mut busy = 0;
        for (helper, part) in group.iter().zip(parts) {
            let sender = helper.keys.as_ref().expect("the helper is not stopped");
            sender
                .send(part.to_vec())
                .expect("a multi-get helper ended");
            busy += 1;
        }
        let mut values = Vec::with_capacity(keys.len());
        values.extend(own.iter().map(|key| (self.get)(key)));
        for helper in group.iter().take(busy) {
            match helper.values.recv().expect("a multi-get helper ended") {
                Ok(part) => values.extend(part),
                Err(payload) => panic::resume_unwind(payload),
            }
        }
        values
    }

    /// A free group. There are as many groups as callers, so one is free unless
    /// more threads call than were announced, and then the call waits.
    fn group(&self) -> MutexGuard<'_, Vec<Helper>> {
        // Only spreads the first try of each thread, so the order is free.
        static THREADS: AtomicUsize = AtomicUsize::new(0);
        thread_local!(static FIRST: usize = THREADS.fetch_add(1, Ordering::Relaxed));
        let first = FIRST.with(|first| *first) % self.groups.len();
        for offset in 0..self.groups.len() {
            match self.groups[(first + offset) % self.groups.len()].try_lock() {
                Ok(group) => return group,
                Err(TryLockError::WouldBlock) => {}
                Err(TryLockError::Poisoned(_)) => panic!("a multi-get panicked before"),
            }
        }
        self.groups[first]
            .lock()
            .expect("a multi-get panicked before")
    }
}

#[cfg(test)]
#[path = "parallel_get_tests.rs"]
mod tests;
