//! A native multi-get made of single-key `Db::get` calls on prestarted threads.
//!
//! Each caller gets one group of `width - 1` helpers for the life of the
//! backend; no thread is created inside a timed call. The caller reads one
//! contiguous part itself and sends one contiguous part to each helper. Results
//! are assembled in key order. A store error is returned after every busy
//! helper reply is drained; a helper panic is resumed in the caller.

use crate::backend::BackendResult;
use std::any::Any;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::thread::{self, JoinHandle};
use tidehunter::minibytes::Bytes;

type Values = Vec<Option<Bytes>>;
type Reply = Result<BackendResult<Values>, Box<dyn Any + Send>>;
/// The single-key read of the store, shared by the helpers and the callers.
type Get = Arc<dyn Fn(&[u8]) -> BackendResult<Option<Bytes>> + Send + Sync>;

/// Both channels have capacity 1. A group serves one call at a time and a call
/// sends each helper at most one part, so no send waits for room. Dropping
/// `keys` ends the helper loop before it joins.
struct Helper {
    keys: Option<SyncSender<Vec<Bytes>>>,
    values: Receiver<Reply>,
    thread: Option<JoinHandle<()>>,
}

impl Helper {
    fn spawn(get: Get) -> io::Result<Self> {
        let (keys, requests) = sync_channel::<Vec<Bytes>>(1);
        let (replies, values) = sync_channel(1);
        let thread = thread::Builder::new()
            .name("native-multi-get".to_owned())
            .spawn(move || {
                for part in requests {
                    // A panic is returned to the caller, which resumes it.
                    let read = panic::catch_unwind(AssertUnwindSafe(|| {
                        part.iter()
                            .map(|key| get(key))
                            .collect::<BackendResult<Values>>()
                    }));
                    if replies.send(read).is_err() {
                        return;
                    }
                }
            })?;
        Ok(Self {
            keys: Some(keys),
            values,
            thread: Some(thread),
        })
    }
}

impl Drop for Helper {
    fn drop(&mut self) {
        // Close the request channel before joining, or the helper waits forever.
        self.keys = None;
        if let Some(thread) = self.thread.take() {
            // A read panic was already handed to its caller.
            let _ = thread.join();
        }
    }
}

pub(crate) struct ParallelGet {
    get: Get,
    groups: Vec<Mutex<Vec<Helper>>>,
}

impl ParallelGet {
    /// `callers` groups of `width - 1` helpers each.
    pub(crate) fn new(
        get: impl Fn(&[u8]) -> BackendResult<Option<Bytes>> + Send + Sync + 'static,
        callers: usize,
        width: usize,
    ) -> io::Result<Self> {
        if callers == 0 || width <= 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a parallel native multi-get needs callers > 0 and width > 1",
            ));
        }
        let get: Get = Arc::new(get);
        let mut groups = Vec::with_capacity(callers);
        for _ in 0..callers {
            let mut helpers = Vec::with_capacity(width - 1);
            for _ in 1..width {
                helpers.push(Helper::spawn(Arc::clone(&get))?);
            }
            groups.push(Mutex::new(helpers));
        }
        Ok(Self { get, groups })
    }

    /// The values of `keys`, in the order of the keys.
    pub(crate) fn get_many(&self, keys: &[Bytes]) -> BackendResult<Values> {
        let group = self.group();
        let part = keys.len().div_ceil(group.len() + 1).max(1);
        let mut parts = keys.chunks(part);
        let own = parts.next().unwrap_or_default();
        let mut busy = 0;
        for (helper, part) in group.iter().zip(parts) {
            let sender = helper.keys.as_ref().expect("the helper is not stopped");
            sender
                .send(part.to_vec())
                .expect("a native multi-get helper ended");
            busy += 1;
        }
        let mut values = Vec::with_capacity(keys.len());
        let mut first_error = None;
        for key in own {
            match (self.get)(key) {
                Ok(value) => values.push(value),
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    // Keep the result positions defined while the call may fail.
                    values.push(None);
                }
            }
        }
        for helper in group.iter().take(busy) {
            match helper.values.recv().expect("a native multi-get helper ended") {
                Ok(Ok(part)) => values.extend(part),
                Ok(Err(error)) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
                Err(payload) => panic::resume_unwind(payload),
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(values)
    }

    /// A free group. There are as many groups as caller threads; a call from a
    /// different thread waits for a free group instead of sharing helpers.
    fn group(&self) -> MutexGuard<'_, Vec<Helper>> {
        // Only spreads the first group try of each caller across the groups;
        // no other state is published or paired with this counter, so Relaxed
        // is enough. Correctness does not depend on the group chosen.
        static THREADS: AtomicUsize = AtomicUsize::new(0);
        thread_local!(static FIRST: usize = THREADS.fetch_add(1, Ordering::Relaxed));
        let first = FIRST.with(|first| *first) % self.groups.len();
        for offset in 0..self.groups.len() {
            match self.groups[(first + offset) % self.groups.len()].try_lock() {
                Ok(group) => return group,
                Err(TryLockError::WouldBlock) => {}
                Err(TryLockError::Poisoned(_)) => panic!("a native multi-get panicked before"),
            }
        }
        self.groups[first]
            .lock()
            .expect("a native multi-get panicked before")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(values: &[u8]) -> Vec<Bytes> {
        values
            .iter()
            .map(|value| Bytes::from(vec![*value]))
            .collect()
    }

    #[test]
    fn preserves_key_order_duplicates_and_misses() {
        let get = |key: &[u8]| -> BackendResult<Option<Bytes>> {
            if key == b"\x03" {
                Ok(None)
            } else {
                Ok(Some(Bytes::from(key.to_vec())))
            }
        };
        let parallel = ParallelGet::new(get, 2, 4).unwrap();
        let input = keys(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 4]);
        let values = parallel.get_many(&input).unwrap();
        assert_eq!(values.len(), input.len());
        for (value, key) in values.iter().zip(&input) {
            if key.as_ref() == b"\x03" {
                assert!(value.is_none());
            } else {
                assert_eq!(value.as_deref(), Some(key.as_ref()));
            }
        }
    }

    #[test]
    fn returns_a_helper_error() {
        let get = |key: &[u8]| -> BackendResult<Option<Bytes>> {
            if key == b"\x02" {
                Err("deliberate native read error".into())
            } else {
                Ok(Some(Bytes::from(key.to_vec())))
            }
        };
        let parallel = ParallelGet::new(get, 1, 4).unwrap();
        let error = parallel.get_many(&keys(&[0, 1, 2, 3, 4])).unwrap_err();
        assert!(error.to_string().contains("deliberate native read error"));
    }

    #[test]
    #[should_panic(expected = "deliberate native read panic")]
    fn resumes_a_helper_panic_in_the_caller() {
        let get = |key: &[u8]| -> BackendResult<Option<Bytes>> {
            if key == b"\x02" {
                panic!("deliberate native read panic");
            }
            Ok(Some(Bytes::from(key.to_vec())))
        };
        let parallel = ParallelGet::new(get, 1, 4).unwrap();
        let _ = parallel.get_many(&keys(&[0, 1, 2, 3, 4]));
    }

    #[test]
    fn rejects_width_one_or_no_callers() {
        let get = |_: &[u8]| -> BackendResult<Option<Bytes>> { Ok(None) };
        assert!(ParallelGet::new(get, 1, 1).is_err());
        assert!(ParallelGet::new(get, 0, 4).is_err());
    }
}
