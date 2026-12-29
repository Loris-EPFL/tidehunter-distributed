use super::*;
use crate::metrics::Metrics;
use std::sync::Barrier;

fn cache_with_metrics(max_bytes: usize) -> (PositionCache, Arc<Metrics>) {
    let metrics = Metrics::new();
    let cache = PositionCache::new(
        max_bytes,
        Box::new(|_| true),
        metrics.decompress_cache_metrics(),
    );
    (cache, metrics)
}

fn cache(max_bytes: usize) -> PositionCache {
    cache_with_metrics(max_bytes).0
}

fn body(len: usize, fill: u8) -> Bytes {
    Bytes::from(vec![fill; len])
}

fn fill(cache: &PositionCache, pos: WalPosition, b: Bytes) -> CacheOutcome {
    cache.get_or_fill(pos, move || b)
}

/// Positions that map to the same shard, so eviction tests exercise a
/// single clock ring deterministically.
fn same_shard_positions(cache: &PositionCache, n: usize) -> Vec<WalPosition> {
    let target = cache.shard_index(WalPosition::test_value(0));
    (0..u64::MAX)
        .map(WalPosition::test_value)
        .filter(|p| cache.shard_index(*p) == target)
        .take(n)
        .collect()
}

/// A position guaranteed to hash to a different shard than `other`.
fn position_in_other_shard(cache: &PositionCache, other: WalPosition) -> WalPosition {
    (0..u64::MAX)
        .map(WalPosition::test_value)
        .find(|p| cache.shard_index(*p) != cache.shard_index(other))
        .unwrap()
}

#[test]
fn get_returns_cached_body() {
    let cache = cache(8 * 1024);
    let pos = WalPosition::test_value(7);
    assert!(cache.get(pos).is_none());
    assert!(matches!(
        fill(&cache, pos, body(100, 1)),
        CacheOutcome::Filled(_)
    ));
    assert_eq!(cache.get(pos).unwrap(), body(100, 1));
    assert_eq!(cache.peek(pos).unwrap(), body(100, 1));
    assert!(matches!(
        cache.get_or_fill(pos, || unreachable!("cached")),
        CacheOutcome::Hit(_)
    ));
}

#[test]
fn remove_drops_body_and_reports_it() {
    let (cache, metrics) = cache_with_metrics(8 * 1024);
    let pos = WalPosition::test_value(5);
    assert!(!cache.remove(pos));
    let _: CacheOutcome = fill(&cache, pos, body(100, 1));
    assert_eq!(100, metrics.decompress_cache_bytes.get());
    assert!(cache.remove(pos));
    assert!(cache.get(pos).is_none());
    assert!(cache.is_empty());
    assert_eq!(0, metrics.decompress_cache_bytes.get());
    assert!(!cache.remove(pos));
}

#[test]
fn peek_does_not_wait_on_in_flight_fill() {
    let cache = Arc::new(cache(8 * 1024));
    let pos = WalPosition::test_value(1);
    let in_fill = Arc::new(Barrier::new(2));
    let finish = Arc::new(Barrier::new(2));
    let leader = {
        let cache = cache.clone();
        let in_fill = in_fill.clone();
        let finish = finish.clone();
        std::thread::spawn(move || {
            let _: CacheOutcome = cache.get_or_fill(pos, move || {
                in_fill.wait();
                finish.wait();
                body(100, 1)
            });
        })
    };
    in_fill.wait();
    // The fill is in flight: `get` would block here, `peek` must not.
    assert!(cache.peek(pos).is_none());
    finish.wait();
    leader.join().unwrap();
    assert_eq!(cache.peek(pos).unwrap(), body(100, 1));
}

#[test]
fn second_chance_protects_referenced_entries() {
    // Budget fits two 400-byte bodies, not three.
    let (cache, metrics) = cache_with_metrics(1000);
    let pos = same_shard_positions(&cache, 3);
    let _: CacheOutcome = fill(&cache, pos[0], body(400, 0));
    let _: CacheOutcome = fill(&cache, pos[1], body(400, 1));
    assert_eq!(0, metrics.decompress_cache_evictions.get());
    // Touch pos[0]: its referenced bit protects it over pos[1].
    let _: Option<Bytes> = cache.get(pos[0]);
    let _: CacheOutcome = fill(&cache, pos[2], body(400, 2));
    assert!(cache.get(pos[1]).is_none());
    assert_eq!(cache.get(pos[0]).unwrap(), body(400, 0));
    assert_eq!(cache.get(pos[2]).unwrap(), body(400, 2));
    assert_eq!(1, metrics.decompress_cache_evictions.get());
}

#[test]
fn remove_during_fill_retains_nothing() {
    let (cache, metrics) = cache_with_metrics(8 * 1024);
    let cache = Arc::new(cache);
    let pos = WalPosition::test_value(1);
    let in_fill = Arc::new(Barrier::new(2));
    let finish = Arc::new(Barrier::new(2));
    let leader = {
        let cache = cache.clone();
        let in_fill = in_fill.clone();
        let finish = finish.clone();
        std::thread::spawn(move || {
            cache.get_or_fill(pos, move || {
                in_fill.wait();
                finish.wait();
                body(100, 1)
            })
        })
    };
    in_fill.wait();
    // Retired while the fill is in flight: nothing resident to drop yet.
    assert!(!cache.remove(pos));
    finish.wait();
    // The leader still gets its body, but the cache keeps nothing.
    assert_eq!(leader.join().unwrap().into_body(), body(100, 1));
    assert!(cache.peek(pos).is_none());
    assert!(cache.is_empty());
    assert_eq!(0, metrics.decompress_cache_bytes.get());
    // A later fill of the same position is retained as usual.
    let _: CacheOutcome = fill(&cache, pos, body(100, 2));
    assert_eq!(cache.peek(pos).unwrap(), body(100, 2));
}

#[test]
fn oversized_body_returned_but_not_cached() {
    let (cache, metrics) = cache_with_metrics(1000);
    let pos = WalPosition::test_value(3);
    let outcome = fill(&cache, pos, body(1001, 0));
    assert_eq!(outcome.into_body(), body(1001, 0));
    assert!(cache.get(pos).is_none());
    assert!(cache.is_empty());
    assert_eq!(1, metrics.decompress_cache_rejected.get());
    assert_eq!(0, metrics.decompress_cache_bytes.get());
}

#[test]
fn budget_is_global_across_shards() {
    let cache = cache(1000);
    for i in 0..8 {
        let _: CacheOutcome = fill(&cache, WalPosition::test_value(i), body(400, i as u8));
    }
    assert!(cache.bytes.load(Ordering::Relaxed) <= 1000);
}

#[test]
fn remove_via_unreachable_keeps_ring_consistent() {
    let (cache, metrics) = {
        let metrics = Metrics::new();
        let reachable = Arc::new(AtomicBool::new(true));
        let flag = reachable.clone();
        let cache = PositionCache::new(
            1000,
            Box::new(move |_| flag.load(Ordering::Relaxed)),
            metrics.decompress_cache_metrics(),
        );
        (CacheAndFlag { cache, reachable }, metrics)
    };
    let pos = same_shard_positions(&cache.cache, 4);
    let _: CacheOutcome = fill(&cache.cache, pos[0], body(300, 0));
    let _: CacheOutcome = fill(&cache.cache, pos[1], body(300, 1));
    // Reclaim: every position reports unreachable; the next get drops
    // pos[0] instead of serving it.
    cache.reachable.store(false, Ordering::Relaxed);
    assert!(cache.cache.get(pos[0]).is_none());
    cache.reachable.store(true, Ordering::Relaxed);
    // The stale entry is gone even now that the flag is back.
    assert!(cache.cache.get(pos[0]).is_none());
    assert_eq!(cache.cache.get(pos[1]).unwrap(), body(300, 1));
    assert_eq!(300, cache.cache.bytes.load(Ordering::Relaxed));
    assert_eq!(300, metrics.decompress_cache_bytes.get());
    // Fill past the budget: eviction walks the clock ring, which must
    // have stayed consistent with the slots across the removal. The get
    // above referenced pos[1], so second chance protects it and the
    // un-referenced pos[2] is evicted instead.
    let _: CacheOutcome = fill(&cache.cache, pos[2], body(400, 2));
    let _: CacheOutcome = fill(&cache.cache, pos[3], body(400, 3));
    assert_eq!(cache.cache.get(pos[1]).unwrap(), body(300, 1));
    assert!(cache.cache.get(pos[2]).is_none());
    assert_eq!(cache.cache.get(pos[3]).unwrap(), body(400, 3));
    assert_eq!(700, cache.cache.bytes.load(Ordering::Relaxed));
}

struct CacheAndFlag {
    cache: PositionCache,
    reachable: Arc<AtomicBool>,
}

#[test]
fn fill_settles_budget_within_shard() {
    let cache = cache(1000);
    let pos = same_shard_positions(&cache, 2);
    let _: CacheOutcome = fill(&cache, pos[0], body(900, 0));
    let _: CacheOutcome = fill(&cache, pos[1], body(900, 1));
    // The second fill's sweep wraps around to this shard and evicts the
    // older un-referenced body; the newcomer survives.
    assert!(cache.bytes.load(Ordering::Relaxed) <= 1000);
    assert!(cache.get(pos[0]).is_none());
    assert_eq!(cache.get(pos[1]).unwrap(), body(900, 1));
}

#[test]
fn trim_settles_budget_across_shards() {
    let cache = cache(1000);
    let a = WalPosition::test_value(0);
    let b = position_in_other_shard(&cache, a);
    let _: CacheOutcome = fill(&cache, a, body(900, 0));
    let _: CacheOutcome = fill(&cache, b, body(900, 1));
    // The sweep starting after b's shard reaches a's shard and evicts
    // its cold body; the newcomer survives.
    assert!(cache.bytes.load(Ordering::Relaxed) <= 1000);
    assert!(cache.get(a).is_none());
    assert_eq!(cache.get(b).unwrap(), body(900, 1));
}

#[test]
fn gauge_tracks_retained_bytes() {
    let (cache, metrics) = cache_with_metrics(8 * 1024);
    let _: CacheOutcome = fill(&cache, WalPosition::test_value(1), body(500, 1));
    assert_eq!(500, metrics.decompress_cache_bytes.get());
}

#[test]
fn occupied_gate_covers_in_flight_fills() {
    let cache = Arc::new(cache(8 * 1024));
    assert!(cache.is_empty());
    let in_fill = Arc::new(Barrier::new(2));
    let finish = Arc::new(Barrier::new(2));
    let leader = {
        let cache = cache.clone();
        let in_fill = in_fill.clone();
        let finish = finish.clone();
        std::thread::spawn(move || {
            let _: CacheOutcome = cache.get_or_fill(WalPosition::test_value(1), move || {
                in_fill.wait();
                finish.wait();
                body(100, 1)
            });
        })
    };
    in_fill.wait();
    // A fill is in flight: the gate must report non-empty so read paths
    // probe (and join the fill) instead of duplicating the frame read.
    assert!(!cache.is_empty());
    finish.wait();
    leader.join().unwrap();
    assert!(!cache.is_empty());
}

#[test]
fn concurrent_misses_fill_once() {
    let cache = Arc::new(cache(1024 * 1024));
    let pos = WalPosition::test_value(11);
    let fills = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(8));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let cache = cache.clone();
            let fills = fills.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                let outcome = cache.get_or_fill(pos, || {
                    let _: usize = fills.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(std::time::Duration::from_millis(20));
                    body(512, 7)
                });
                assert_eq!(outcome.into_body(), body(512, 7));
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(1, fills.load(Ordering::Relaxed));
}

#[test]
fn waiters_recover_from_failed_leader() {
    let cache = Arc::new(cache(1024 * 1024));
    let pos = WalPosition::test_value(13);
    let leader_running = Arc::new(Barrier::new(2));
    let leader = {
        let cache = cache.clone();
        let leader_running = leader_running.clone();
        std::thread::spawn(move || {
            let _: CacheOutcome = cache.get_or_fill(pos, || {
                leader_running.wait();
                panic!("simulated corrupt frame");
            });
        })
    };
    leader_running.wait();
    // Whether this waits on the doomed leader (RetryRead: it released
    // its frame copy) or arrives after the cleanup (leads itself), it
    // must end up producing the body.
    let outcome = loop {
        match cache.get_or_fill(pos, || body(64, 9)) {
            CacheOutcome::RetryRead => continue,
            outcome => break outcome,
        }
    };
    assert_eq!(outcome.into_body(), body(64, 9));
    assert!(leader.join().is_err());
    assert_eq!(cache.get(pos).unwrap(), body(64, 9));
}

#[test]
fn concurrent_access_is_safe() {
    let cache = Arc::new(cache(64 * 1024));
    let threads: Vec<_> = (0..4)
        .map(|t| {
            let cache = cache.clone();
            std::thread::spawn(move || {
                for i in 0..1000u64 {
                    let pos = WalPosition::test_value(i % 32);
                    if let Some(hit) = cache.get(pos) {
                        assert_eq!(hit.len(), 512);
                    } else {
                        let _: CacheOutcome = cache.get_or_fill(pos, || body(512, t));
                    }
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
}
