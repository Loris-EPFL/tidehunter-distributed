use super::*;

#[test]
fn routing_hash_is_deterministic_and_spreads_sequential_inputs() {
    let hash = |n: u64| {
        StableHasher::new()
            .bytes(&[3])
            .bytes(&n.to_le_bytes())
            .finish()
    };
    assert_eq!(hash(7), hash(7));
    assert_ne!(hash(0), hash(1));
    let mut buckets = [0usize; 16];
    for n in 0..4096 {
        buckets[(hash(n) & 15) as usize] += 1;
    }
    // Sequential cell ids must not pile on a few shards.
    assert!(buckets.iter().all(|&count| (192..=320).contains(&count)));
}
