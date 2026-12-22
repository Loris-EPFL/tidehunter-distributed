use super::OperationState;
use std::hash::BuildHasher;

/// Ids as the Sui adapter builds them: the epoch, then a counter.
fn id(counter: u64) -> [u8; 16] {
    let mut operation = [0; 16];
    operation[..8].copy_from_slice(&7u64.to_le_bytes());
    operation[8..].copy_from_slice(&counter.to_le_bytes());
    operation
}

/// Consecutive counters, and counters that differ only in high bits, spread
/// over the low bits that pick a shard and over the top seven bits that a
/// `HashMap` keeps as its probe tag.
#[test]
fn counter_ids_spread_over_shards_and_tags() {
    let state = OperationState::new();
    for stride in [1, 1 << 40] {
        let mut shards = [0u32; 64];
        let mut tags = [0u32; 128];
        for counter in 0..64 * 256 {
            let hash = state.hash_one(id(counter * stride));
            shards[hash as usize % 64] += 1;
            tags[(hash >> 57) as usize] += 1;
        }
        assert!(
            shards.iter().all(|&count| (160..=360).contains(&count)),
            "stride {stride}: {shards:?}"
        );
        assert!(
            tags.iter().all(|&count| (64..=192).contains(&count)),
            "stride {stride}: {tags:?}"
        );
    }
}
