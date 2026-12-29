use super::*;
use crate::crc::CrcReadError;
use crate::file_reader::FileReader;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const BLOB: &[u8] = &[7u8; 256];

fn blob_file(dir: &Path) -> Arc<File> {
    let path = dir.join("blob");
    let mut file = File::create(&path).unwrap();
    file.write_all(BLOB).unwrap();
    Arc::new(File::open(&path).unwrap())
}

fn file_range(file: &Arc<File>) -> FileRange {
    FileRange::new(FileReader::new(file.clone(), false), 0..BLOB.len() as u64)
}

/// The whole index entry payload: the two-byte prefix (entry type,
/// keyspace) followed by the blob.
fn frame_payload() -> Bytes {
    let mut payload = vec![0xEE, 0x01];
    payload.extend_from_slice(BLOB);
    Bytes::from(payload)
}

fn read_all(reader: &IndexBlobFill) -> Bytes {
    reader.read(0..reader.len())
}

/// A cache whose frame read serves the validated payload, as `Wal::read`
/// does in production.
fn cache(max_bytes: usize, min_bytes: usize) -> (Arc<IndexBlobCache>, Arc<Metrics>) {
    cache_with(
        max_bytes,
        min_bytes,
        Box::new(|_| true),
        Box::new(|_| Ok(Some(frame_payload()))),
    )
}

fn cache_with(
    max_bytes: usize,
    min_bytes: usize,
    reachable: ReachabilityCheck,
    read_frame: FrameRead,
) -> (Arc<IndexBlobCache>, Arc<Metrics>) {
    let metrics = Metrics::new();
    let cache = IndexBlobCache::new(max_bytes, min_bytes, reachable, read_frame, &metrics);
    (Arc::new(cache), metrics)
}

/// A frame read that counts its calls and returns `result` each time.
fn counting_frame_read(
    calls: Arc<AtomicUsize>,
    result: impl Fn() -> Result<Option<Bytes>, WalError> + Send + Sync + 'static,
) -> FrameRead {
    Box::new(move |_| {
        let _: usize = calls.fetch_add(1, Ordering::SeqCst);
        result()
    })
}

#[test]
fn admission_floor_and_budget() {
    let (cache, metrics) = cache(1024, 100);
    assert!(!cache.admit(0));
    assert!(!cache.admit(99));
    assert!(cache.admit(100));
    assert!(cache.admit(1024));
    assert_eq!(0, metrics.index_blob_cache_rejected.get());
    // Larger than the budget: never admitted, counted as rejected.
    assert!(!cache.admit(1025));
    assert_eq!(1, metrics.index_blob_cache_rejected.get());
}

#[test]
fn lazy_reader_fills_once_then_serves_from_cache() {
    let dir = tempdir::TempDir::new("index-blob-cache").unwrap();
    let file = blob_file(dir.path());
    let (cache, metrics) = cache(1024, 1);
    let pos = WalPosition::test_value(42);
    assert!(cache.peek(pos).is_none());

    let reader = cache.lazy_reader(pos, file_range(&file));
    assert_eq!(BLOB.len(), reader.len());
    assert_eq!(ReadType::Cached, reader.read_type());
    assert_eq!(BLOB, read_all(&reader).as_ref());
    // Resolved once: the second read returns the same bytes without a fill.
    assert_eq!(&BLOB[10..20], reader.read(10..20).as_ref());
    assert_eq!(ReadType::Syscall, reader.read_type());
    assert_eq!(1, metrics.index_blob_cache_fills.get());
    assert_eq!(0, metrics.index_blob_cache_hits.get());
    assert_eq!(BLOB.len() as i64, metrics.index_blob_cache_bytes.get());

    // Resident now: the lock-side probe hits ...
    assert_eq!(BLOB, cache.peek(pos).unwrap().as_ref());
    assert_eq!(1, metrics.index_blob_cache_hits.get());
    // ... and so does a lazy reader built from a miss that raced the fill.
    let reader = cache.lazy_reader(pos, file_range(&file));
    assert_eq!(BLOB, read_all(&reader).as_ref());
    assert_eq!(ReadType::Cached, reader.read_type());
    assert_eq!(1, metrics.index_blob_cache_fills.get());
    assert_eq!(2, metrics.index_blob_cache_hits.get());
}

#[test]
fn fill_reads_the_file_when_the_frame_was_reclaimed() {
    let dir = tempdir::TempDir::new("index-blob-cache").unwrap();
    let file = blob_file(dir.path());
    let calls = Arc::new(AtomicUsize::new(0));
    let (cache, metrics) = cache_with(
        1024,
        1,
        Box::new(|_| true),
        counting_frame_read(calls.clone(), || Ok(None)),
    );
    let pos = WalPosition::test_value(42);
    // The reader's own descriptor serves the bytes; nothing is retained.
    let reader = cache.lazy_reader(pos, file_range(&file));
    assert_eq!(BLOB, read_all(&reader).as_ref());
    assert_eq!(ReadType::Syscall, reader.read_type());
    assert_eq!(0, metrics.index_blob_cache_bytes.get());
    assert_eq!(0, metrics.index_blob_cache_unreadable.get());
    assert!(cache.peek(pos).is_none());
    // Later readers of the retired position do not try again.
    let reader = cache.lazy_reader(pos, file_range(&file));
    assert_eq!(BLOB, read_all(&reader).as_ref());
    assert_eq!(ReadType::Syscall, reader.read_type());
    assert_eq!(1, calls.load(Ordering::SeqCst));
}

#[test]
fn fill_bypasses_the_cache_on_an_unreadable_frame() {
    let dir = tempdir::TempDir::new("index-blob-cache").unwrap();
    let file = blob_file(dir.path());
    let calls = Arc::new(AtomicUsize::new(0));
    let (cache, metrics) = cache_with(
        1024,
        1,
        Box::new(|_| true),
        counting_frame_read(calls.clone(), || {
            Err(WalError::Crc(CrcReadError::CrcMismatch))
        }),
    );
    let pos = WalPosition::test_value(42);
    // The raw bytes the plain reader would serve, never retained.
    let reader = cache.lazy_reader(pos, file_range(&file));
    assert_eq!(BLOB, read_all(&reader).as_ref());
    assert_eq!(ReadType::Syscall, reader.read_type());
    assert_eq!(1, metrics.index_blob_cache_unreadable.get());
    assert_eq!(0, metrics.index_blob_cache_bytes.get());
    assert_eq!(0, metrics.index_blob_cache_drops.get());
    assert!(cache.peek(pos).is_none());
    // Later readers bypass without another frame read.
    let reader = cache.lazy_reader(pos, file_range(&file));
    assert_eq!(&BLOB[..16], reader.read(0..16).as_ref());
    assert_eq!(ReadType::Syscall, reader.read_type());
    assert_eq!(1, calls.load(Ordering::SeqCst));
    assert_eq!(1, metrics.index_blob_cache_unreadable.get());
}

#[test]
#[should_panic(expected = "does not match the reader")]
fn fill_panics_when_the_frame_does_not_match_the_reader() {
    let dir = tempdir::TempDir::new("index-blob-cache").unwrap();
    let file = blob_file(dir.path());
    let (cache, _) = cache_with(
        1024,
        1,
        Box::new(|_| true),
        Box::new(|_| Ok(Some(Bytes::from(vec![0xEE, 0x01, 1, 2, 3])))),
    );
    let reader = cache.lazy_reader(WalPosition::test_value(42), file_range(&file));
    let _: Bytes = read_all(&reader);
}

#[test]
fn remove_drops_resident_blob() {
    let dir = tempdir::TempDir::new("index-blob-cache").unwrap();
    let file = blob_file(dir.path());
    let (cache, metrics) = cache(1024, 1);
    let pos = WalPosition::test_value(42);
    let _: Bytes = read_all(&cache.lazy_reader(pos, file_range(&file)));
    assert_eq!(BLOB.len() as i64, metrics.index_blob_cache_bytes.get());
    cache.remove(pos);
    assert_eq!(1, metrics.index_blob_cache_drops.get());
    assert_eq!(0, metrics.index_blob_cache_bytes.get());
    assert!(cache.peek(pos).is_none());
}

#[test]
fn remove_during_fill_serves_the_leader_but_retains_nothing() {
    let dir = tempdir::TempDir::new("index-blob-cache").unwrap();
    let file = blob_file(dir.path());
    let in_fill = Arc::new(Barrier::new(2));
    let finish = Arc::new(Barrier::new(2));
    let (cache, metrics) = {
        let in_fill = in_fill.clone();
        let finish = finish.clone();
        cache_with(
            1024,
            1,
            Box::new(|_| true),
            Box::new(move |_| {
                in_fill.wait();
                finish.wait();
                Ok(Some(frame_payload()))
            }),
        )
    };
    let pos = WalPosition::test_value(42);
    let leader = {
        let reader = cache.lazy_reader(pos, file_range(&file));
        std::thread::spawn(move || (read_all(&reader), reader.read_type()))
    };
    in_fill.wait();
    // Retired while the fill is in flight.
    cache.remove(pos);
    finish.wait();
    let (blob, read_type) = leader.join().unwrap();
    assert_eq!(BLOB, blob.as_ref());
    assert_eq!(ReadType::Syscall, read_type);
    assert_eq!(1, metrics.index_blob_cache_fills.get());
    assert_eq!(0, metrics.index_blob_cache_drops.get());
    assert_eq!(0, metrics.index_blob_cache_bytes.get());
    assert!(cache.peek(pos).is_none());
}

#[test]
fn remove_before_fill_bypasses_the_cache() {
    let dir = tempdir::TempDir::new("index-blob-cache").unwrap();
    let file = blob_file(dir.path());
    let calls = Arc::new(AtomicUsize::new(0));
    let (cache, metrics) = cache_with(
        1024,
        1,
        Box::new(|_| true),
        counting_frame_read(calls.clone(), || Ok(Some(frame_payload()))),
    );
    let pos = WalPosition::test_value(42);
    // A reader built before the level swap, resolving after the drop.
    let reader = cache.lazy_reader(pos, file_range(&file));
    cache.remove(pos);
    assert_eq!(BLOB, read_all(&reader).as_ref());
    assert_eq!(ReadType::Syscall, reader.read_type());
    assert_eq!(0, calls.load(Ordering::SeqCst));
    assert_eq!(0, metrics.index_blob_cache_fills.get());
    assert_eq!(0, metrics.index_blob_cache_bytes.get());
    assert!(cache.peek(pos).is_none());
}

#[test]
fn peek_misses_unreachable_blob() {
    let dir = tempdir::TempDir::new("index-blob-cache").unwrap();
    let file = blob_file(dir.path());
    let reachable = Arc::new(AtomicBool::new(true));
    let flag = reachable.clone();
    let (cache, metrics) = cache_with(
        1024,
        1,
        Box::new(move |_| flag.load(Ordering::Relaxed)),
        Box::new(|_| Ok(Some(frame_payload()))),
    );
    let pos = WalPosition::test_value(42);
    let _: Bytes = read_all(&cache.lazy_reader(pos, file_range(&file)));
    assert!(cache.peek(pos).is_some());
    reachable.store(false, Ordering::Relaxed);
    assert!(cache.peek(pos).is_none());
    assert_eq!(0, metrics.index_blob_cache_bytes.get());
}

#[test]
fn concurrent_lazy_readers_fill_once() {
    let dir = tempdir::TempDir::new("index-blob-cache").unwrap();
    let file = blob_file(dir.path());
    let (cache, metrics) = cache(1024, 1);
    let pos = WalPosition::test_value(42);
    const THREADS: usize = 8;
    let barrier = Arc::new(Barrier::new(THREADS));
    let threads: Vec<_> = (0..THREADS)
        .map(|_| {
            let reader = cache.lazy_reader(pos, file_range(&file));
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                assert_eq!(BLOB, read_all(&reader).as_ref());
                reader.read_type()
            })
        })
        .collect();
    let leaders = threads
        .into_iter()
        .map(|t| t.join().unwrap())
        .filter(|read_type| *read_type == ReadType::Syscall)
        .count();
    assert_eq!(1, leaders);
    assert_eq!(1, metrics.index_blob_cache_fills.get());
    assert_eq!((THREADS - 1) as u64, metrics.index_blob_cache_hits.get());
}
