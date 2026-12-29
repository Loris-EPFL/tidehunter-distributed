//! The connector without Python: a bounded job queue, worker threads, per-key
//! results and an eventfd for completions, as LMCache's native connector
//! interface needs them.

use blake2::digest::consts::U32;
use blake2::{Blake2b, Digest};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use tidehunter::minibytes::Bytes;

use crate::KEY_BYTES;

/// Start of every stored value: magic, key length (little endian), the LMCache
/// key, then the payload.
const MAGIC: [u8; 4] = *b"TLC1";
const HEADER_BYTES: usize = MAGIC.len() + 4;
/// Room a batch needs beside its values: batch header, and per entry the hash
/// key and record headers.
const BATCH_MARGIN: usize = 4096;
const ENTRY_MARGIN: usize = 128;
/// Keys of one exists call into the engine.
const EXISTS_CHUNK: usize = 1024;

pub type Key = [u8; KEY_BYTES];

/// Memory lent by the caller until the job's completion is handed back.
///
/// # Safety
/// While the value lives, `ptr()` is the start of `len()` bytes that stay
/// allocated and do not move, readable, and writable when `writable()`. During
/// a set job nobody writes them; during a get job nobody else reads or writes
/// them. (LMCache's L1 buffer gives exactly this until the completion.) `ptr()`
/// may be anything when `len()` is zero.
pub unsafe trait HostBuffer: Send + 'static {
    fn ptr(&self) -> *mut u8;
    fn len(&self) -> usize;
    fn writable(&self) -> bool;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The key value store below the connector. Errors are text: they reach the
/// caller and the log, nothing branches on them.
pub trait Store: Send + Sync + 'static {
    /// Commits `entries` as one atomic batch.
    fn put(&self, entries: Vec<(Key, Bytes)>) -> Result<(), String>;
    /// Deletes `keys` as one atomic batch.
    fn delete(&self, keys: &[Key]) -> Result<(), String>;
    /// One result per key, in order.
    fn get(&self, keys: &[Key]) -> Vec<Result<Option<Bytes>, String>>;
    /// One result per key, in order.
    fn exists(&self, keys: &[Key]) -> Vec<Result<bool, String>>;
    /// Asks the store to reclaim the space of deleted values; does not wait.
    fn reclaim(&self) -> Result<(), String>;
    fn close(self) -> Result<(), String>;
}

#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub workers: usize,
    /// Jobs waiting for a worker; a submit above it fails at once.
    pub queue_depth: usize,
    /// Value bytes one engine call carries, so a large LMCache batch is split.
    /// A single larger value goes alone.
    pub chunk_bytes: usize,
    /// The store's limit of one atomic batch.
    pub batch_bytes: usize,
    pub batch_operations: usize,
    /// Reclaim space after this many deleted keys; 0 never.
    pub reclaim_after_deletes: usize,
}

pub enum Op<B> {
    Set(Vec<(String, B)>),
    Get(Vec<(String, B)>),
    Exists(Vec<String>),
    Delete(Vec<String>),
}

pub struct Completion<B> {
    pub id: u64,
    /// `None` when every key succeeded; a key that is not found is a success.
    pub error: Option<String>,
    /// Per key: stored, loaded, found or deleted.
    pub results: Vec<bool>,
    /// The lent buffers, returned so that the submitting side releases them.
    pub buffers: Vec<B>,
}

/// Collects the failed keys of one job.
#[derive(Default)]
struct Failures {
    keys: usize,
    first: Option<String>,
}

impl Failures {
    fn add(&mut self, keys: usize, message: impl FnOnce() -> String) {
        self.keys += keys;
        if self.first.is_none() {
            self.first = Some(message());
        }
    }

    fn finish(self, total: usize) -> Option<String> {
        self.first
            .map(|first| format!("{} of {total} keys failed; first: {first}", self.keys))
    }
}

pub fn hash_key(key: &str) -> Key {
    Blake2b::<U32>::digest(key.as_bytes()).into()
}

fn encode(key: &str, payload: &[u8]) -> Result<Bytes, String> {
    let key_len = u32::try_from(key.len()).map_err(|_| "the key is too long".to_owned())?;
    let mut record = Vec::with_capacity(HEADER_BYTES + key.len() + payload.len());
    record.extend_from_slice(&MAGIC);
    record.extend_from_slice(&key_len.to_le_bytes());
    record.extend_from_slice(key.as_bytes());
    record.extend_from_slice(payload);
    Ok(record.into())
}

/// The payload of a stored record that was written for `key`.
fn decode<'a>(key: &str, record: &'a [u8]) -> Result<&'a [u8], &'static str> {
    let header = record
        .get(..HEADER_BYTES)
        .ok_or("the stored value is cut")?;
    if header[..MAGIC.len()] != MAGIC {
        return Err("the stored value was not written by this connector");
    }
    let key_len = header[MAGIC.len()..]
        .try_into()
        .map(u32::from_le_bytes)
        .map_err(|_| "the stored value is cut")?;
    let rest = &record[HEADER_BYTES..];
    let stored = rest
        .get(..key_len as usize)
        .ok_or("the stored value is cut")?;
    if stored != key.as_bytes() {
        return Err("the stored value belongs to another key");
    }
    Ok(&rest[stored.len()..])
}

fn readable<B: HostBuffer>(buffer: &B) -> &[u8] {
    if buffer.is_empty() {
        return &[];
    }
    // SAFETY: by the `HostBuffer` contract the pointer is valid for reads of
    // `len()` bytes and nobody writes them during a set job. The slice borrows
    // `buffer`, so it cannot outlive the loan.
    unsafe { std::slice::from_raw_parts(buffer.ptr(), buffer.len()) }
}

fn fill<B: HostBuffer>(buffer: &B, payload: &[u8]) -> Result<(), String> {
    if !buffer.writable() {
        return Err("the load buffer is read only".to_owned());
    }
    if payload.len() != buffer.len() {
        return Err(format!(
            "stored payload has {} bytes, the load buffer {}",
            payload.len(),
            buffer.len()
        ));
    }
    if !payload.is_empty() {
        // SAFETY: the buffer is writable for `len()` bytes, which equals the
        // source length, and nobody else accesses it during a get job
        // (`HostBuffer`). `payload` is the store's own allocation, so the two
        // do not overlap.
        unsafe {
            std::ptr::copy_nonoverlapping(payload.as_ptr(), buffer.ptr(), payload.len());
        }
    }
    Ok(())
}

struct Shared<S, B> {
    store: S,
    options: Options,
    done: Mutex<Vec<Completion<B>>>,
    event: OwnedFd,
    deletes: AtomicUsize,
}

impl<S: Store, B: HostBuffer> Shared<S, B> {
    fn publish(&self, completion: Completion<B>) {
        self.done
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(completion);
        let one = 1u64.to_ne_bytes();
        // SAFETY: `event` is an open eventfd and `one` is 8 readable bytes. The
        // write adds to the counter and cannot block below `u64::MAX`.
        let written =
            unsafe { libc::write(self.event.as_raw_fd(), one.as_ptr().cast(), one.len()) };
        assert_eq!(written, 8, "eventfd write: {}", io::Error::last_os_error());
    }

    fn run(&self, id: u64, op: Op<B>) -> Completion<B> {
        match op {
            Op::Set(entries) => self.set(id, entries),
            Op::Get(entries) => self.get(id, entries),
            Op::Exists(keys) => self.exists(id, &keys),
            Op::Delete(keys) => self.delete(id, &keys),
        }
    }

    fn set(&self, id: u64, entries: Vec<(String, B)>) -> Completion<B> {
        let options = &self.options;
        let largest = options.batch_bytes.saturating_sub(BATCH_MARGIN);
        let chunk_limit = options.chunk_bytes.min(largest);
        let mut results = vec![false; entries.len()];
        let mut failures = Failures::default();
        // The keys of the chunk under construction and its records: only one
        // chunk's copies exist at a time.
        let mut members = Vec::new();
        let mut records = Vec::new();
        let mut bytes = 0;
        let mut commit =
            |members: &mut Vec<usize>, records: &mut Vec<(Key, Bytes)>, failures: &mut Failures| {
                if records.is_empty() {
                    return;
                }
                match self.store.put(std::mem::take(records)) {
                    Ok(()) => members.iter().for_each(|&at: &usize| results[at] = true),
                    Err(error) => failures.add(members.len(), || error),
                }
                members.clear();
            };
        for (at, (key, buffer)) in entries.iter().enumerate() {
            let size = HEADER_BYTES + key.len() + buffer.len() + ENTRY_MARGIN;
            if size > largest {
                failures.add(1, || {
                    format!(
                        "key {key}: a value of {} bytes does not fit one batch of {} bytes",
                        buffer.len(),
                        options.batch_bytes
                    )
                });
                continue;
            }
            if bytes + size > chunk_limit || records.len() == options.batch_operations {
                commit(&mut members, &mut records, &mut failures);
                bytes = 0;
            }
            match encode(key, readable(buffer)) {
                Ok(record) => {
                    members.push(at);
                    records.push((hash_key(key), record));
                    bytes += size;
                }
                Err(error) => failures.add(1, || error),
            }
        }
        commit(&mut members, &mut records, &mut failures);
        let mut error = failures.finish(results.len());
        if let Some(error) = &mut error {
            self.remove_stored(&entries, &mut results, error);
        }
        Completion {
            id,
            error,
            results,
            buffers: entries.into_iter().map(|(_, buffer)| buffer).collect(),
        }
    }

    /// Removes the keys a failed set did store. LMCache records the keys of a
    /// set only when the whole request succeeded, so it would never evict
    /// them. A key that an earlier set stored goes with them: a later miss,
    /// never a wrong value.
    fn remove_stored(&self, entries: &[(String, B)], results: &mut [bool], error: &mut String) {
        let stored: Vec<usize> = (0..results.len()).filter(|&at| results[at]).collect();
        for chunk in stored.chunks(self.options.batch_operations) {
            let hashes: Vec<Key> = chunk.iter().map(|&at| hash_key(&entries[at].0)).collect();
            match self.store.delete(&hashes) {
                Ok(()) => chunk.iter().for_each(|&at| results[at] = false),
                Err(cause) => {
                    *error = format!(
                        "{error}; {} stored keys could not be removed: {cause}",
                        chunk.len()
                    );
                }
            }
        }
    }

    fn get(&self, id: u64, entries: Vec<(String, B)>) -> Completion<B> {
        let mut results = vec![false; entries.len()];
        let mut failures = Failures::default();
        let mut start = 0;
        while start < entries.len() {
            // One engine call holds all its values in memory at once.
            let mut end = start + 1;
            let mut bytes = entries[start].1.len();
            while end < entries.len()
                && bytes + entries[end].1.len() <= self.options.chunk_bytes
                && end - start < self.options.batch_operations
            {
                bytes += entries[end].1.len();
                end += 1;
            }
            let keys: Vec<Key> = entries[start..end]
                .iter()
                .map(|(key, _)| hash_key(key))
                .collect();
            let mut values = self.store.get(&keys).into_iter();
            for (at, (key, buffer)) in entries.iter().enumerate().take(end).skip(start) {
                let loaded = match values.next() {
                    Some(Ok(Some(record))) => decode(key, &record)
                        .map_err(str::to_owned)
                        .and_then(|payload| fill(buffer, payload))
                        .map(|()| true),
                    Some(Ok(None)) => Ok(false),
                    Some(Err(error)) => Err(error),
                    None => Err("the store returned too few results".to_owned()),
                };
                match loaded {
                    Ok(loaded) => results[at] = loaded,
                    Err(error) => failures.add(1, || format!("key {key}: {error}")),
                }
            }
            start = end;
        }
        Completion {
            id,
            error: failures.finish(results.len()),
            results,
            buffers: entries.into_iter().map(|(_, buffer)| buffer).collect(),
        }
    }

    fn exists(&self, id: u64, keys: &[String]) -> Completion<B> {
        let mut results = Vec::with_capacity(keys.len());
        let mut failures = Failures::default();
        for chunk in keys.chunks(EXISTS_CHUNK) {
            let hashes: Vec<Key> = chunk.iter().map(|key| hash_key(key)).collect();
            let mut found = self.store.exists(&hashes).into_iter();
            for key in chunk {
                match found.next() {
                    Some(Ok(found)) => results.push(found),
                    other => {
                        results.push(false);
                        failures.add(1, || match other {
                            Some(Err(error)) => format!("key {key}: {error}"),
                            _ => "the store returned too few results".to_owned(),
                        });
                    }
                }
            }
        }
        Completion {
            id,
            error: failures.finish(results.len()),
            results,
            buffers: Vec::new(),
        }
    }

    fn delete(&self, id: u64, keys: &[String]) -> Completion<B> {
        let mut results = Vec::with_capacity(keys.len());
        let mut failures = Failures::default();
        let mut deleted = 0;
        for chunk in keys.chunks(self.options.batch_operations.max(1)) {
            let hashes: Vec<Key> = chunk.iter().map(|key| hash_key(key)).collect();
            match self.store.delete(&hashes) {
                Ok(()) => {
                    deleted += chunk.len();
                    results.resize(results.len() + chunk.len(), true);
                }
                Err(error) => {
                    results.resize(results.len() + chunk.len(), false);
                    failures.add(chunk.len(), || error);
                }
            }
        }
        let mut error = failures.finish(results.len());
        let every = self.options.reclaim_after_deletes;
        // `Relaxed`: the counter only decides when to ask for a reclaim; no
        // data is published through it. Two workers that both cross the limit
        // ask twice, and the store merges the requests.
        if every > 0 && self.deletes.fetch_add(deleted, Ordering::Relaxed) + deleted >= every {
            self.deletes.store(0, Ordering::Relaxed);
            if let Err(cause) = self.store.reclaim() {
                let note = format!("space reclaim failed to start: {cause}");
                error = Some(match error {
                    Some(error) => format!("{error}; {note}"),
                    None => note,
                });
            }
        }
        Completion {
            id,
            error,
            results,
            buffers: Vec::new(),
        }
    }
}

type Job<B> = (u64, Op<B>);

/// Dropping it closes the queue, lets the workers finish every queued job and
/// joins them.
struct Workers<B> {
    queue: Option<SyncSender<Job<B>>>,
    threads: Vec<JoinHandle<()>>,
}

impl<B> Drop for Workers<B> {
    fn drop(&mut self) {
        drop(self.queue.take());
        for thread in self.threads.drain(..) {
            // A panic aborts the process in release builds; in tests it is
            // reported by the test harness itself.
            let _ = thread.join();
        }
    }
}

pub struct Connector<S: Store, B: HostBuffer> {
    // Declared first: dropped first, so the workers are gone before the store.
    workers: Workers<B>,
    shared: Arc<Shared<S, B>>,
    next_id: AtomicU64,
}

fn work<S: Store, B: HostBuffer>(shared: &Shared<S, B>, queue: &Mutex<Receiver<Job<B>>>) {
    loop {
        // The guard is dropped at the end of this statement: a worker holds
        // the queue only while it takes a job, never while it runs one.
        let job = queue.lock().unwrap_or_else(PoisonError::into_inner).recv();
        let Ok((id, op)) = job else { return };
        shared.publish(shared.run(id, op));
    }
}

fn eventfd() -> io::Result<OwnedFd> {
    // SAFETY: eventfd takes integers only.
    let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` was just created and nothing else owns it.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

impl<S: Store, B: HostBuffer> Connector<S, B> {
    pub fn new(store: S, options: Options) -> io::Result<Self> {
        if options.workers == 0 || options.queue_depth == 0 || options.batch_operations == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "workers, queue depth and batch operations must be positive",
            ));
        }
        let (queue, receiver) = sync_channel(options.queue_depth);
        let receiver = Arc::new(Mutex::new(receiver));
        let shared = Arc::new(Shared {
            store,
            options,
            done: Mutex::new(Vec::new()),
            event: eventfd()?,
            deletes: AtomicUsize::new(0),
        });
        let mut workers = Workers {
            queue: Some(queue),
            threads: Vec::with_capacity(options.workers),
        };
        for index in 0..options.workers {
            let shared = Arc::clone(&shared);
            let receiver = Arc::clone(&receiver);
            workers.threads.push(
                std::thread::Builder::new()
                    .name(format!("th-lmcache-{index}"))
                    .spawn(move || work(&shared, &receiver))?,
            );
        }
        Ok(Self {
            workers,
            shared,
            next_id: AtomicU64::new(1),
        })
    }

    /// Readable while completions wait.
    pub fn event_fd(&self) -> RawFd {
        self.shared.event.as_raw_fd()
    }

    /// Queues `op` without blocking and returns its id. A full queue fails the
    /// job at once through its completion.
    pub fn submit(&self, op: Op<B>) -> u64 {
        // `Relaxed`: ids only have to be unique.
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let Some(queue) = &self.workers.queue else {
            unreachable!("the queue closes only when the connector is dropped");
        };
        if let Err(refused) = queue.try_send((id, op)) {
            let (cause, (id, op)) = match refused {
                TrySendError::Full(job) => ("the job queue is full", job),
                TrySendError::Disconnected(job) => ("the workers have stopped", job),
            };
            let (keys, buffers) = match op {
                Op::Set(entries) | Op::Get(entries) => (
                    entries.len(),
                    entries.into_iter().map(|(_, buffer)| buffer).collect(),
                ),
                Op::Exists(keys) | Op::Delete(keys) => (keys.len(), Vec::new()),
            };
            self.shared.publish(Completion {
                id,
                error: Some(format!("{keys} of {keys} keys failed; first: {cause}")),
                results: vec![false; keys],
                buffers,
            });
        }
        id
    }

    pub fn drain(&self) -> Vec<Completion<B>> {
        let mut counter = [0u8; 8];
        // Reset the counter before taking the list: a completion published in
        // between is taken now and leaves at most a spurious wake behind; the
        // other order could lose its wake.
        // SAFETY: `event` is an open non-blocking eventfd and `counter` is 8
        // writable bytes. EAGAIN (nothing to reset) needs no handling.
        unsafe {
            libc::read(self.event_fd(), counter.as_mut_ptr().cast(), counter.len());
        }
        std::mem::take(
            &mut *self
                .shared
                .done
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Finishes every queued job, closes the store and returns the completions
    /// that were not drained.
    pub fn close(self) -> (Vec<Completion<B>>, Result<(), String>) {
        let Self {
            workers, shared, ..
        } = self;
        drop(workers);
        let Some(shared) = Arc::into_inner(shared) else {
            return (Vec::new(), Err("a worker is still running".to_owned()));
        };
        let done = shared
            .done
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        (done, shared.store.close())
    }
}

#[cfg(test)]
mod tests;
