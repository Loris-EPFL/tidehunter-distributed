use super::*;
use crate::engine::EngineStore;
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc;
use std::time::Duration;

/// A buffer the test owns; `drops` counts the ones handed back and dropped.
struct TestBuffer {
    ptr: *mut u8,
    len: usize,
    writable: bool,
    drops: Arc<AtomicUsize>,
}

// SAFETY: the pointer comes from `Box::into_raw` and is freed only in `drop`;
// the buffer has one owner at a time, the job that carries it or the test.
unsafe impl Send for TestBuffer {}

// SAFETY: as above, the allocation is `len` bytes, lives as long as the value
// and is reached only through it.
unsafe impl HostBuffer for TestBuffer {
    fn ptr(&self) -> *mut u8 {
        self.ptr
    }

    fn len(&self) -> usize {
        self.len
    }

    fn writable(&self) -> bool {
        self.writable
    }
}

impl TestBuffer {
    fn new(bytes: Vec<u8>, drops: &Arc<AtomicUsize>) -> Self {
        let len = bytes.len();
        Self {
            ptr: Box::into_raw(bytes.into_boxed_slice()).cast(),
            len,
            writable: true,
            drops: Arc::clone(drops),
        }
    }

    fn bytes(&self) -> &[u8] {
        readable(self)
    }
}

impl Drop for TestBuffer {
    fn drop(&mut self) {
        // SAFETY: `ptr` and `len` are those of the boxed slice `new` leaked,
        // and this is the only place that frees it.
        drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(self.ptr, self.len)) });
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

/// An in-memory store that can fail chosen keys and hold writes back.
#[derive(Default)]
struct Faulty {
    values: Arc<Mutex<HashMap<Key, Bytes>>>,
    /// Calls that touch this key fail.
    fail: Option<Key>,
    fail_delete: bool,
    /// Each put waits for one message.
    gate: Option<Mutex<mpsc::Receiver<()>>>,
    puts: Arc<AtomicUsize>,
    reclaims: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
}

impl Store for Faulty {
    fn put(&self, entries: Vec<(Key, Bytes)>) -> Result<(), String> {
        if let Some(gate) = &self.gate {
            gate.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20))
                .map_err(|error| error.to_string())?;
        }
        self.puts.fetch_add(1, Ordering::SeqCst);
        if entries.iter().any(|(key, _)| Some(*key) == self.fail) {
            return Err("injected put failure".to_owned());
        }
        self.values.lock().unwrap().extend(entries);
        Ok(())
    }

    fn delete(&self, keys: &[Key]) -> Result<(), String> {
        if self.fail_delete {
            return Err("injected delete failure".to_owned());
        }
        let mut values = self.values.lock().unwrap();
        keys.iter().for_each(|key| {
            values.remove(key);
        });
        Ok(())
    }

    fn get(&self, keys: &[Key]) -> Vec<Result<Option<Bytes>, String>> {
        let values = self.values.lock().unwrap();
        keys.iter()
            .map(|key| {
                if Some(*key) == self.fail {
                    Err("injected get failure".to_owned())
                } else {
                    Ok(values.get(key).cloned())
                }
            })
            .collect()
    }

    fn exists(&self, keys: &[Key]) -> Vec<Result<bool, String>> {
        let values = self.values.lock().unwrap();
        keys.iter()
            .map(|key| Ok(values.contains_key(key)))
            .collect()
    }

    fn reclaim(&self) -> Result<(), String> {
        self.reclaims.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn close(self) -> Result<(), String> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

fn options() -> Options {
    Options {
        workers: 2,
        queue_depth: 64,
        chunk_bytes: 1 << 20,
        batch_bytes: 4 << 20,
        batch_operations: 16,
        reclaim_after_deletes: 0,
    }
}

/// Waits for `count` completions and returns them ordered by id.
fn wait<S: Store>(
    connector: &Connector<S, TestBuffer>,
    count: usize,
) -> Vec<Completion<TestBuffer>> {
    let mut done = Vec::new();
    while done.len() < count {
        let mut poll = libc::pollfd {
            fd: connector.event_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid pollfd.
        let ready = unsafe { libc::poll(&mut poll, 1, 30_000) };
        assert_eq!(ready, 1, "no completion within 30 s");
        done.extend(connector.drain());
    }
    done.sort_by_key(|completion| completion.id);
    done
}

fn pattern(seed: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|index| (index.wrapping_mul(31) + index / 251 + seed * 7) as u8)
        .collect()
}

fn set(
    connector: &Connector<impl Store, TestBuffer>,
    entries: &[(&str, usize, usize)],
    drops: &Arc<AtomicUsize>,
) -> u64 {
    connector.submit(Op::Set(
        entries
            .iter()
            .map(|&(key, seed, len)| (key.to_owned(), TestBuffer::new(pattern(seed, len), drops)))
            .collect(),
    ))
}

fn get(
    connector: &Connector<impl Store, TestBuffer>,
    entries: &[(&str, usize)],
    drops: &Arc<AtomicUsize>,
) -> u64 {
    connector.submit(Op::Get(
        entries
            .iter()
            .map(|&(key, len)| (key.to_owned(), TestBuffer::new(vec![0xee; len], drops)))
            .collect(),
    ))
}

/// No thread and no descriptor, so Miri can check the raw pointer reads and
/// writes: `cargo miri test --lib lent_buffers`.
#[test]
fn lent_buffers_are_read_and_written_within_their_bounds() {
    let drops = Arc::new(AtomicUsize::new(0));
    for len in [0, 1, 4097] {
        let source = TestBuffer::new(pattern(5, len), &drops);
        let record = encode("key", readable(&source)).unwrap();
        let target = TestBuffer::new(vec![0; len], &drops);
        fill(&target, decode("key", &record).unwrap()).unwrap();
        assert_eq!(target.bytes(), pattern(5, len));
        assert!(fill(&target, &pattern(5, len + 1)).is_err());
        assert_eq!(
            decode("kez", &record),
            Err("the stored value belongs to another key")
        );
    }
    assert!(decode("key", b"TLC1\xff\xff\xff\xffkey").is_err());
    assert_eq!(drops.load(Ordering::SeqCst), 6);
}

#[test]
fn a_failed_chunk_and_a_failed_key_are_reported_per_key() {
    let drops = Arc::new(AtomicUsize::new(0));
    let store = Faulty {
        fail: Some(hash_key("bad")),
        ..Faulty::default()
    };
    // Chunks of 1 MiB: two values of 600 KiB never share one, so the failing
    // commit comes between two that succeed.
    let connector = Connector::new(store, options()).unwrap();
    let len = 600 * 1024;
    set(&connector, &[("a", 1, len), ("c", 3, len)], &drops);
    assert!(wait(&connector, 1)[0].error.is_none());
    set(
        &connector,
        &[("d", 4, len), ("bad", 2, len), ("e", 5, len)],
        &drops,
    );
    let done = wait(&connector, 1);
    let error = done[0].error.as_deref().unwrap();
    assert!(
        error.contains("1 of 3") && error.contains("injected put failure"),
        "{error}"
    );
    // LMCache forgets the keys of a failed request, so none of them may stay.
    assert_eq!(done[0].results, [false, false, false]);
    connector.submit(Op::Exists(["a", "c", "d", "e"].map(str::to_owned).to_vec()));
    assert_eq!(wait(&connector, 1)[0].results, [true, true, false, false]);

    get(
        &connector,
        &[("a", len), ("bad", len), ("c", len), ("absent", 8)],
        &drops,
    );
    let done = wait(&connector, 1);
    assert_eq!(done[0].results, [true, false, true, false]);
    let error = done[0].error.as_deref().unwrap();
    assert!(
        error.contains("1 of 4") && error.contains("injected get failure"),
        "{error}"
    );
    assert_eq!(done[0].buffers[0].bytes(), pattern(1, len));
    assert_eq!(done[0].buffers[2].bytes(), pattern(3, len));
    assert!(done[0].buffers[1].bytes().iter().all(|&byte| byte == 0xee));
}

#[test]
fn stored_keys_that_cannot_be_removed_are_reported() {
    let drops = Arc::new(AtomicUsize::new(0));
    let store = Faulty {
        fail: Some(hash_key("bad")),
        fail_delete: true,
        ..Faulty::default()
    };
    let connector = Connector::new(store, options()).unwrap();
    let len = 600 * 1024;
    set(&connector, &[("a", 1, len), ("bad", 2, len)], &drops);
    let done = wait(&connector, 1);
    assert_eq!(done[0].results, [true, false]);
    let error = done[0].error.as_deref().unwrap();
    assert!(
        error.contains("1 stored keys could not be removed: injected delete failure"),
        "{error}"
    );
}

#[test]
fn a_buffer_of_the_wrong_size_or_kind_is_refused_and_left_alone() {
    let drops = Arc::new(AtomicUsize::new(0));
    let connector = Connector::new(Faulty::default(), options()).unwrap();
    set(&connector, &[("a", 1, 100), ("empty", 3, 0)], &drops);
    assert!(wait(&connector, 1)[0].error.is_none());
    set(&connector, &[("f", 4, 10), ("too-big", 2, 4 << 20)], &drops);
    let done = wait(&connector, 1);
    assert_eq!(done[0].results, [false, false]);
    assert!(
        done[0]
            .error
            .as_deref()
            .unwrap()
            .contains("does not fit one batch")
    );

    get(
        &connector,
        &[("a", 99), ("a", 101), ("a", 100), ("empty", 0)],
        &drops,
    );
    let done = wait(&connector, 1);
    assert_eq!(done[0].results, [false, false, true, true]);
    let error = done[0].error.as_deref().unwrap();
    assert!(
        error.contains("2 of 4") && error.contains("stored payload has 100 bytes"),
        "{error}"
    );
    for buffer in &done[0].buffers[..2] {
        assert!(buffer.bytes().iter().all(|&byte| byte == 0xee));
    }
    assert_eq!(done[0].buffers[2].bytes(), pattern(1, 100));

    let mut read_only = TestBuffer::new(vec![0xee; 100], &drops);
    read_only.writable = false;
    connector.submit(Op::Get(vec![("a".to_owned(), read_only)]));
    let done = wait(&connector, 1);
    assert_eq!(done[0].results, [false]);
    assert!(done[0].error.as_deref().unwrap().contains("read only"));
    assert!(done[0].buffers[0].bytes().iter().all(|&byte| byte == 0xee));
}

#[test]
fn a_value_stored_for_another_key_is_not_returned() {
    let drops = Arc::new(AtomicUsize::new(0));
    let values = Arc::new(Mutex::new(HashMap::from([
        (hash_key("a"), encode("other", &[1, 2, 3]).unwrap()),
        (hash_key("b"), Bytes::from(vec![9u8; 16])),
    ])));
    let store = Faulty {
        values,
        ..Faulty::default()
    };
    let connector = Connector::new(store, options()).unwrap();
    get(&connector, &[("a", 3), ("b", 8)], &drops);
    let done = wait(&connector, 1);
    assert_eq!(done[0].results, [false, false]);
    assert!(done[0].error.as_deref().unwrap().contains("another key"));
    assert!(done[0].buffers[0].bytes().iter().all(|&byte| byte == 0xee));
}

#[test]
fn close_finishes_the_queued_jobs_and_returns_every_buffer() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (release, gate) = mpsc::channel();
    let store = Faulty {
        gate: Some(Mutex::new(gate)),
        ..Faulty::default()
    };
    let (values, closed) = (Arc::clone(&store.values), Arc::clone(&store.closed));
    let connector = Connector::new(store, options()).unwrap();
    let keys: Vec<String> = (0..10).map(|index| format!("key-{index}")).collect();
    for (index, key) in keys.iter().enumerate() {
        set(&connector, &[(key, index, 1000)], &drops);
    }
    // Every put waits, so all ten jobs are in flight or queued when close
    // starts; the releases arrive while close waits.
    let releaser = std::thread::spawn(move || {
        for _ in 0..10 {
            std::thread::sleep(Duration::from_millis(5));
            release.send(()).unwrap();
        }
    });
    let (done, result) = connector.close();
    releaser.join().unwrap();
    result.unwrap();
    assert!(closed.load(Ordering::SeqCst));
    assert_eq!(done.len(), 10);
    assert!(done.iter().all(|completion| completion.error.is_none()));
    assert_eq!(values.lock().unwrap().len(), 10);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(done);
    assert_eq!(drops.load(Ordering::SeqCst), 10);
}

#[test]
fn a_full_queue_fails_the_job_at_once_and_keeps_its_buffers() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (release, gate) = mpsc::channel();
    let store = Faulty {
        gate: Some(Mutex::new(gate)),
        ..Faulty::default()
    };
    let connector = Connector::new(
        store,
        Options {
            workers: 1,
            queue_depth: 1,
            ..options()
        },
    )
    .unwrap();
    // The worker takes one job and waits in its put, one job waits in the
    // queue; of three submits at least one is refused, without blocking.
    let ids: Vec<u64> = (0..3)
        .map(|index| set(&connector, &[("k", index, 10)], &drops))
        .collect();
    let refused = wait(&connector, 1);
    assert!(
        refused[0]
            .error
            .as_deref()
            .unwrap()
            .contains("queue is full")
    );
    assert_eq!(refused[0].results, [false]);
    assert_eq!(refused[0].buffers.len(), 1);
    assert!(ids.contains(&refused[0].id));
    for _ in 0..3 {
        release.send(()).unwrap();
    }
    let rest = wait(&connector, 3 - refused.len());
    assert!(rest.iter().all(|completion| completion.error.is_none()));
    assert_eq!(rest.len() + refused.len(), 3);
}

#[test]
fn space_reclaim_is_asked_for_after_enough_deletes() {
    let store = Faulty::default();
    let reclaims = Arc::clone(&store.reclaims);
    let connector: Connector<_, TestBuffer> = Connector::new(
        store,
        Options {
            reclaim_after_deletes: 3,
            ..options()
        },
    )
    .unwrap();
    let delete = |keys: &[&str]| {
        connector.submit(Op::Delete(keys.iter().map(ToString::to_string).collect()));
        let done = wait(&connector, 1);
        assert_eq!(done[0].results, vec![true; keys.len()]);
    };
    delete(&["a", "b"]);
    assert_eq!(reclaims.load(Ordering::SeqCst), 0);
    delete(&["c"]);
    assert_eq!(reclaims.load(Ordering::SeqCst), 1);
    delete(&["d", "e"]);
    assert_eq!(reclaims.load(Ordering::SeqCst), 1);
}

#[test]
fn the_single_node_engine_round_trips_large_batches_across_a_reopen() {
    let directory = std::env::temp_dir().join(format!("th-lmcache-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let drops = Arc::new(AtomicUsize::new(0));
    let open = || {
        let (store, limit) = EngineStore::open_native(&directory).unwrap();
        Connector::new(
            store,
            Options {
                chunk_bytes: 16 << 20,
                batch_bytes: limit.bytes,
                batch_operations: limit.operations,
                ..options()
            },
        )
        .unwrap()
    };
    // Six values of 8 MiB are split into chunks of at most 16 MiB.
    let keys: Vec<String> = (0..6).map(|index| format!("model@0@{index:04x}")).collect();
    let len = 8 << 20;
    let connector = open();
    let entries: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(index, key)| (key.as_str(), index, len))
        .collect();
    set(&connector, &entries, &drops);
    assert!(wait(&connector, 1)[0].error.is_none());
    connector.submit(Op::Delete(vec![keys[1].clone()]));
    assert!(wait(&connector, 1)[0].error.is_none());
    let (done, closed) = connector.close();
    assert!(done.is_empty());
    closed.unwrap();

    let connector = open();
    connector.submit(Op::Exists(keys.clone()));
    assert_eq!(
        wait(&connector, 1)[0].results,
        [true, false, true, true, true, true]
    );
    let wanted: Vec<_> = keys.iter().map(|key| (key.as_str(), len)).collect();
    get(&connector, &wanted, &drops);
    let done = wait(&connector, 1);
    assert!(done[0].error.is_none(), "{:?}", done[0].error);
    assert_eq!(done[0].results, [true, false, true, true, true, true]);
    for (index, buffer) in done[0].buffers.iter().enumerate() {
        if index != 1 {
            assert!(buffer.bytes() == pattern(index, len), "value {index}");
        }
    }
    connector.close().1.unwrap();
    std::fs::remove_dir_all(&directory).unwrap();
}
